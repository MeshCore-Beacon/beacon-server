// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

// Package presence batches the per-packet presence bookkeeping (observer and
// packet last-seen bumps) that would otherwise hit Postgres as one tiny
// transaction per observation. Repeat writes are absorbed in memory and
// flushed on an interval as one batched statement per table; first-time
// writes (new observer, new packet, new broker pair) still write through so
// rows exist before anything references them.
package presence

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/MeshCore-Beacon/beacon-server/internal/ingest"
	"github.com/google/uuid"
)

// Store is the database surface the coalescer decorates: the full ingest
// interface plus the batched flush queries.
type Store interface {
	ingest.DB

	// TouchObservers applies coalesced last_seen bumps, observation_count
	// deltas and last_iata for the given observer IDs in one statement. An
	// IATA only replaces one heard earlier (iataAts), so a late flush can't regress it.
	TouchObservers(ctx context.Context, ids []uuid.UUID, seen []time.Time, counts []int32, iatas []string, iataAts []time.Time) error

	// TouchObserverBrokers applies coalesced last_seen/last_packet_at bumps
	// for the given (observer, broker) pairs in one statement, with the newest
	// received packet and the newest one that carried signal. A zero time is none.
	TouchObserverBrokers(ctx context.Context, ids []uuid.UUID, brokers []string, seen, packets, received, signal []time.Time) error

	// TouchPackets applies coalesced last_heard_at bumps for the given packet
	// hashes in one statement, and adds each hash's comma-joined brokers ("" for
	// none) to the packet's set.
	TouchPackets(ctx context.Context, hashes [][]byte, heard []time.Time, brokers []string) error

	DeleteOldObservers(ctx context.Context, cutoff time.Time) ([]uuid.UUID, error)
}

type identity struct {
	id   uuid.UUID
	name string
	seen time.Time
}

type observerBump struct {
	seen   time.Time
	count  int32
	iata   string
	iataAt time.Time
}

type brokerBump struct{ seen, packet, received, signal time.Time }

type brokerKey struct {
	id     uuid.UUID
	broker string
}

// Coalescer wraps a Store and absorbs repeat presence writes in memory,
// flushing them on an interval. All other ingest.DB calls pass through.
type Coalescer struct {
	Store
	flushInterval time.Duration
	packetTTL     time.Duration
	now           func() time.Time

	mu             sync.Mutex
	identities     map[string]identity // pubkey -> observer row
	identityFills  map[string]uint64   // newest outstanding cache miss per pubkey
	nextFill       uint64
	dirtyObservers map[uuid.UUID]observerBump
	knownBrokers   map[brokerKey]struct{}
	dirtyBrokers   map[brokerKey]brokerBump
	knownIATAs     map[string]struct{}
	packetsSeen    map[string]time.Time // hash -> last observation
	dirtyPackets   map[string]time.Time
	// packetBrokers holds, for each suppressed hash, the brokers already written or queued; newPacketBrokers
	// the ones the next flush adds. A packet arrives through a handful of brokers, so these are short slices.
	packetBrokers    map[string][]string
	newPacketBrokers map[string][]string
}

// New creates a Coalescer flushing every flushInterval. packetTTL controls
// how long a quiet packet hash stays suppressed before a re-observation
// writes through again.
func New(store Store, flushInterval, packetTTL time.Duration) *Coalescer {
	return &Coalescer{
		Store:          store,
		flushInterval:  flushInterval,
		packetTTL:      packetTTL,
		now:            time.Now,
		identities:     make(map[string]identity),
		identityFills:  make(map[string]uint64),
		dirtyObservers: make(map[uuid.UUID]observerBump),
		knownBrokers:   make(map[brokerKey]struct{}),
		dirtyBrokers:   make(map[brokerKey]brokerBump),
		knownIATAs:     make(map[string]struct{}),
		packetsSeen:    make(map[string]time.Time),
		dirtyPackets:   make(map[string]time.Time),

		packetBrokers:    make(map[string][]string),
		newPacketBrokers: make(map[string][]string),
	}
}

// UpsertObserver serves repeat lookups from the identity cache and records a
// last_seen/observation_count bump instead of writing through.
func (c *Coalescer) UpsertObserver(ctx context.Context, pubkey []byte, iata string) (uuid.UUID, string, error) {
	key := string(pubkey)
	c.mu.Lock()
	if ident, ok := c.identities[key]; ok {
		bump := c.dirtyObservers[ident.id]
		bump.seen = c.now()
		bump.count++
		if iata != "" {
			bump.iata, bump.iataAt = iata, bump.seen
		}
		c.dirtyObservers[ident.id] = bump
		ident.seen = bump.seen
		c.identities[key] = ident
		c.mu.Unlock()
		return ident.id, ident.name, nil
	}
	// A status update or prune can invalidate this lookup during the store call.
	c.nextFill++
	fill := c.nextFill
	c.identityFills[key] = fill
	c.mu.Unlock()

	id, name, err := c.Store.UpsertObserver(ctx, pubkey, iata)
	c.mu.Lock()
	if c.identityFills[key] == fill {
		delete(c.identityFills, key)
		if err == nil {
			c.identities[key] = identity{id: id, name: name, seen: c.now()}
		}
	}
	c.mu.Unlock()
	return id, name, err
}

// UpsertObserverBroker writes through the first time a pair is seen and
// records a bump afterwards.
func (c *Coalescer) UpsertObserverBroker(ctx context.Context, observerID uuid.UUID, brokerName string, activity ingest.BrokerActivity) error {
	key := brokerKey{id: observerID, broker: brokerName}
	c.mu.Lock()
	if _, ok := c.knownBrokers[key]; ok {
		bump := c.dirtyBrokers[key]
		bump.seen = c.now()
		if activity >= ingest.BrokerPacket {
			bump.packet = bump.seen
		}
		if activity >= ingest.BrokerReceived {
			bump.received = bump.seen
		}
		if activity >= ingest.BrokerSignal {
			bump.signal = bump.seen
		}
		c.dirtyBrokers[key] = bump
		c.mu.Unlock()
		return nil
	}
	c.mu.Unlock()

	if err := c.Store.UpsertObserverBroker(ctx, observerID, brokerName, activity); err != nil {
		return err
	}
	c.mu.Lock()
	c.knownBrokers[key] = struct{}{}
	c.mu.Unlock()
	return nil
}

// UpsertIATA only hits the store the first time each code shows up; the row
// is insert-once so there is nothing to bump.
func (c *Coalescer) UpsertIATA(ctx context.Context, iata string) error {
	c.mu.Lock()
	if _, ok := c.knownIATAs[iata]; ok {
		c.mu.Unlock()
		return nil
	}
	c.mu.Unlock()

	if err := c.Store.UpsertIATA(ctx, iata); err != nil {
		return err
	}
	c.mu.Lock()
	c.knownIATAs[iata] = struct{}{}
	c.mu.Unlock()
	return nil
}

// UpsertPacket suppresses the last_heard_at bump for hashes seen recently and
// records it for the next flush instead. Hashes with no re-observation within
// packetTTL are forgotten, so the next occurrence writes through again.
func (c *Coalescer) UpsertPacket(ctx context.Context, p ingest.UpsertPacketParams) (bool, error) {
	key := string(p.PacketHash)
	c.mu.Lock()
	if _, ok := c.packetsSeen[key]; ok {
		now := c.now()
		c.packetsSeen[key] = now
		c.dirtyPackets[key] = now
		if p.Broker != "" && !slices.Contains(c.packetBrokers[key], p.Broker) {
			c.packetBrokers[key] = append(c.packetBrokers[key], p.Broker)
			c.newPacketBrokers[key] = append(c.newPacketBrokers[key], p.Broker)
		}
		c.mu.Unlock()
		return false, nil
	}
	c.mu.Unlock()

	// The write-through stores this delivery's broker itself.
	isNew, err := c.Store.UpsertPacket(ctx, p)
	if err != nil {
		return isNew, err
	}
	c.mu.Lock()
	c.packetsSeen[key] = c.now()
	if p.Broker != "" && !slices.Contains(c.packetBrokers[key], p.Broker) {
		c.packetBrokers[key] = append(c.packetBrokers[key], p.Broker)
	}
	c.mu.Unlock()
	return isNew, nil
}

// UpdateObserverStatus passes through and drops the cached identity, since a
// status message can set the display name returned by UpsertObserver.
func (c *Coalescer) UpdateObserverStatus(ctx context.Context, p ingest.UpdateObserverStatusParams) (uuid.UUID, error) {
	id, err := c.Store.UpdateObserverStatus(ctx, p)
	if err == nil {
		c.mu.Lock()
		delete(c.identities, string(p.PublicKey))
		delete(c.identityFills, string(p.PublicKey))
		c.mu.Unlock()
	}
	return id, err
}

// DeleteOldObservers persists cached activity before pruning and forgets IDs so
// returning observers write through. Include identities even if an earlier
// presence flush failed or is still in flight; GREATEST prevents older flushes
// from overwriting this freshness. A failed preparation must not delete rows.
func (c *Coalescer) DeleteOldObservers(ctx context.Context, cutoff time.Time) ([]uuid.UUID, error) {
	c.mu.Lock()
	observers := c.dirtyObservers
	for _, ident := range c.identities {
		bump := observers[ident.id]
		if ident.seen.After(bump.seen) {
			bump.seen = ident.seen
		}
		observers[ident.id] = bump
	}
	c.dirtyObservers = make(map[uuid.UUID]observerBump)
	clear(c.identities)
	clear(c.identityFills)
	clear(c.knownBrokers)
	c.mu.Unlock()
	// The bumps left the coalescer above, so flush them on a context a shutdown does not cancel.
	flushCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), max(c.flushInterval, shutdownFlushTimeout))
	err := c.flushObservers(flushCtx, observers)
	cancel()
	if err != nil {
		return nil, err
	}
	return c.Store.DeleteOldObservers(ctx, cutoff)
}

// shutdownFlushTimeout bounds a flush that must not be cut short by a shutdown: Run's final flush, and the flushes a
// shutdown would otherwise cancel halfway (a ticker flush, the observer cleanup's).
const shutdownFlushTimeout = 10 * time.Second

// Start runs Run in the background until ctx ends. The returned finish waits for Run's final flush to end, then
// flushes the bumps written since. Call it once, after every writer has stopped and before the store's connections
// close: when it returns, no flush is left running.
func (c *Coalescer) Start(ctx context.Context) (finish func(context.Context)) {
	done := make(chan struct{})
	go func() {
		defer close(done)
		c.Run(ctx)
	}()
	return func(fctx context.Context) {
		<-done // Run's final flush is bounded by its own timeout
		c.Flush(fctx)
	}
}

// Run flushes every flush interval until ctx ends, then flushes once more and returns. A flush runs on its own
// context, so a shutdown that starts mid-flush lets it finish instead of dropping its rows.
func (c *Coalescer) Run(ctx context.Context) {
	ticker := time.NewTicker(c.flushInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			if ctx.Err() != nil {
				continue // both ready: take the final flush
			}
			flushCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), max(c.flushInterval, shutdownFlushTimeout))
			c.Flush(flushCtx)
			cancel()
		case <-ctx.Done():
			flushCtx, cancel := context.WithTimeout(context.Background(), shutdownFlushTimeout)
			c.Flush(flushCtx)
			cancel()
			return
		}
	}
}

// Flush writes all dirty presence state to the store in batched statements,
// one per table. Failed batches are dropped rather than retried: presence
// data self-heals on the next observation. A packet's brokers and a broker's
// signal time do not, so those failed batches go back for the next flush.
func (c *Coalescer) Flush(ctx context.Context) {
	c.mu.Lock()
	observers := c.dirtyObservers
	brokers := c.dirtyBrokers
	packets := c.dirtyPackets
	packetBrokers := c.newPacketBrokers
	c.dirtyObservers = make(map[uuid.UUID]observerBump)
	c.dirtyBrokers = make(map[brokerKey]brokerBump)
	c.dirtyPackets = make(map[string]time.Time)
	c.newPacketBrokers = make(map[string][]string)
	cutoff := c.now().Add(-c.packetTTL)
	for key, seen := range c.packetsSeen {
		if seen.Before(cutoff) {
			delete(c.packetsSeen, key)
			delete(c.packetBrokers, key)
		}
	}
	c.mu.Unlock()

	if err := c.flushObservers(ctx, observers); err != nil {
		slog.Error(fmt.Sprintf("presence: flush observers failed (%d rows dropped)", len(observers)), "component", "presence", "error", err)
	}

	if len(brokers) > 0 {
		ids := make([]uuid.UUID, 0, len(brokers))
		names := make([]string, 0, len(brokers))
		seen := make([]time.Time, 0, len(brokers))
		packetTimes := make([]time.Time, 0, len(brokers))
		received := make([]time.Time, 0, len(brokers))
		signal := make([]time.Time, 0, len(brokers))
		for key, ts := range brokers {
			ids = append(ids, key.id)
			names = append(names, key.broker)
			seen = append(seen, ts.seen)
			packetTimes = append(packetTimes, ts.packet)
			received = append(received, ts.received)
			signal = append(signal, ts.signal)
		}
		if err := c.Store.TouchObserverBrokers(ctx, ids, names, seen, packetTimes, received, signal); err != nil {
			slog.Error(fmt.Sprintf("presence: flush observer brokers failed (%d rows requeued)", len(ids)), "component", "presence", "error", err)
			c.requeueBrokers(brokers)
		}
	}

	if len(packets) > 0 {
		hashes := make([][]byte, 0, len(packets))
		heard := make([]time.Time, 0, len(packets))
		brokerLists := make([]string, 0, len(packets))
		for key, ts := range packets {
			hashes = append(hashes, []byte(key))
			heard = append(heard, ts)
			brokerLists = append(brokerLists, strings.Join(packetBrokers[key], ","))
		}
		if err := c.Store.TouchPackets(ctx, hashes, heard, brokerLists); err != nil {
			slog.Error(fmt.Sprintf("presence: flush packets failed (%d rows dropped)", len(hashes)), "component", "presence", "error", err)
			c.requeuePacketBrokers(packets, packetBrokers)
		}
	}
}

// maxRequeuedBrokers bounds what a run of failed flushes can hold back.
const maxRequeuedBrokers = 50000

// requeueBrokers puts a failed broker batch back for the next flush. A lost signal time does not heal by itself:
// later packets without signal would leave the broker looking like it strips. Bumps that arrived during the
// flush are kept, each time as the newer of the two. Past the bound new pairs are dropped.
func (c *Coalescer) requeueBrokers(failed map[brokerKey]brokerBump) {
	c.mu.Lock()
	defer c.mu.Unlock()
	dropped := 0
	for key, old := range failed {
		cur, queued := c.dirtyBrokers[key]
		if !queued && len(c.dirtyBrokers) >= maxRequeuedBrokers {
			dropped++
			continue
		}
		c.dirtyBrokers[key] = brokerBump{
			seen: later(cur.seen, old.seen), packet: later(cur.packet, old.packet),
			received: later(cur.received, old.received), signal: later(cur.signal, old.signal),
		}
	}
	if dropped > 0 {
		slog.Error(fmt.Sprintf("presence: too many observer brokers waiting, dropped %d", dropped), "component", "presence")
	}
}

func later(a, b time.Time) time.Time {
	if b.After(a) {
		return b
	}
	return a
}

// maxRequeuedPacketBrokers bounds what a run of failed flushes can hold back.
const maxRequeuedPacketBrokers = 50000

// requeuePacketBrokers puts the brokers of a failed packet batch back, with their packets' times so the next flush
// carries them. Past the bound they are dropped, like the rest of a failed batch.
func (c *Coalescer) requeuePacketBrokers(packets map[string]time.Time, brokers map[string][]string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for key, names := range brokers {
		if len(c.newPacketBrokers) >= maxRequeuedPacketBrokers {
			slog.Error("presence: too many packet brokers waiting, dropping the rest", "component", "presence")
			return
		}
		for _, n := range names {
			if !slices.Contains(c.newPacketBrokers[key], n) {
				c.newPacketBrokers[key] = append(c.newPacketBrokers[key], n)
			}
		}
		if packets[key].After(c.dirtyPackets[key]) {
			c.dirtyPackets[key] = packets[key]
		}
	}
}

func (c *Coalescer) flushObservers(ctx context.Context, observers map[uuid.UUID]observerBump) error {
	if len(observers) == 0 {
		return nil
	}
	ids := make([]uuid.UUID, 0, len(observers))
	seen := make([]time.Time, 0, len(observers))
	counts := make([]int32, 0, len(observers))
	iatas := make([]string, 0, len(observers))
	iataAts := make([]time.Time, 0, len(observers))
	for id, bump := range observers {
		ids = append(ids, id)
		seen = append(seen, bump.seen)
		counts = append(counts, bump.count)
		iatas = append(iatas, bump.iata)
		iataAts = append(iataAts, bump.iataAt)
	}
	return c.Store.TouchObservers(ctx, ids, seen, counts, iatas, iataAts)
}
