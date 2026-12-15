// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later
package presence

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/MeshCore-Beacon/beacon-server/internal/ingest"
	"github.com/google/uuid"
)

type brokerTestStore struct {
	Store
	initial                         []ingest.BrokerActivity
	seen, packets, received, signal []time.Time
	fail                            bool
	during                          func() // runs while a flush is in flight
}

func (s *brokerTestStore) UpsertObserverBroker(_ context.Context, _ uuid.UUID, _ string, activity ingest.BrokerActivity) error {
	s.initial = append(s.initial, activity)
	return nil
}
func (s *brokerTestStore) TouchObserverBrokers(_ context.Context, _ []uuid.UUID, _ []string, seen, packets, received, signal []time.Time) error {
	if s.during != nil {
		s.during()
	}
	if s.fail {
		return errors.New("down")
	}
	s.seen, s.packets, s.received, s.signal = seen, packets, received, signal
	return nil
}

func TestBrokerPresenceDoesNotInventPacketFreshness(t *testing.T) {
	ctx := context.Background()
	store := &brokerTestStore{}
	c := New(store, time.Second, time.Minute)
	now := time.Now()
	c.now = func() time.Time { return now }
	id := uuid.New()
	c.UpsertObserverBroker(ctx, id, "one", ingest.BrokerSeen)
	c.UpsertObserverBroker(ctx, id, "one", ingest.BrokerSeen)
	c.Flush(ctx)
	if len(store.initial) != 1 || store.initial[0] != ingest.BrokerSeen || !store.packets[0].IsZero() {
		t.Fatal("status-only activity invented a packet")
	}
	now = now.Add(time.Minute)
	packetTime := now
	c.UpsertObserverBroker(ctx, id, "one", ingest.BrokerPacket)
	now = now.Add(time.Minute)
	c.UpsertObserverBroker(ctx, id, "one", ingest.BrokerSeen)
	c.Flush(ctx)
	if !store.seen[0].Equal(now) || !store.packets[0].Equal(packetTime) {
		t.Fatal("later status changed packet freshness")
	}
}

func TestBrokerPresenceTracksSignal(t *testing.T) {
	ctx := context.Background()
	store := &brokerTestStore{}
	c := New(store, time.Second, time.Minute)
	now := time.Now()
	c.now = func() time.Time { return now }
	id := uuid.New()
	// The first sighting writes through with its own activity.
	c.UpsertObserverBroker(ctx, id, "one", ingest.BrokerReceived)
	if len(store.initial) != 1 || store.initial[0] != ingest.BrokerReceived {
		t.Fatalf("write-through = %v", store.initial)
	}
	now = now.Add(time.Minute)
	signalAt := now
	c.UpsertObserverBroker(ctx, id, "one", ingest.BrokerSignal)
	now = now.Add(time.Minute)
	receivedAt := now
	c.UpsertObserverBroker(ctx, id, "one", ingest.BrokerReceived)
	now = now.Add(time.Minute)
	c.UpsertObserverBroker(ctx, id, "one", ingest.BrokerPacket) // a sent packet is not a received one
	c.Flush(ctx)
	if len(store.initial) != 1 {
		t.Fatalf("%d write-throughs, want 1", len(store.initial))
	}
	if !store.packets[0].Equal(now) || !store.received[0].Equal(receivedAt) || !store.signal[0].Equal(signalAt) {
		t.Fatalf("packet %v received %v signal %v", store.packets[0], store.received[0], store.signal[0])
	}
	// Stripped packets alone leave the signal time unset.
	c.UpsertObserverBroker(ctx, id, "one", ingest.BrokerReceived)
	c.Flush(ctx)
	if !store.signal[0].IsZero() || store.received[0].IsZero() {
		t.Fatalf("received %v signal %v", store.received[0], store.signal[0])
	}
}

// A failed flush must not lose the signal time: packets without signal that follow would make the broker look
// like it strips.
func TestBrokerPresenceRequeuesFailedFlush(t *testing.T) {
	ctx := context.Background()
	store := &brokerTestStore{}
	c := New(store, time.Second, time.Minute)
	now := time.Now()
	c.now = func() time.Time { return now }
	id := uuid.New()
	c.UpsertObserverBroker(ctx, id, "one", ingest.BrokerSeen)
	now = now.Add(time.Minute)
	signalAt := now
	c.UpsertObserverBroker(ctx, id, "one", ingest.BrokerSignal)

	// The flush fails, and a packet without signal arrives while it is in flight.
	now = now.Add(time.Minute)
	receivedAt := now
	store.fail = true
	store.during = func() { c.UpsertObserverBroker(ctx, id, "one", ingest.BrokerReceived) }
	c.Flush(ctx)
	if store.signal != nil {
		t.Fatal("failed flush recorded")
	}

	store.fail, store.during = false, nil
	c.Flush(ctx)
	if len(store.signal) != 1 || !store.signal[0].Equal(signalAt) || !store.received[0].Equal(receivedAt) ||
		!store.packets[0].Equal(receivedAt) || !store.seen[0].Equal(receivedAt) {
		t.Fatalf("retry: seen %v packet %v received %v signal %v", store.seen, store.packets, store.received, store.signal)
	}
	// Nothing is left to send again.
	store.signal = nil
	c.Flush(ctx)
	if store.signal != nil {
		t.Fatal("requeued bump flushed twice")
	}
}

func TestBrokerRequeueIsBounded(t *testing.T) {
	c := New(&brokerTestStore{}, time.Second, time.Minute)
	failed := map[brokerKey]brokerBump{}
	for range maxRequeuedBrokers + 10 {
		failed[brokerKey{id: uuid.New(), broker: "one"}] = brokerBump{seen: time.Now()}
	}
	c.requeueBrokers(failed)
	if len(c.dirtyBrokers) != maxRequeuedBrokers {
		t.Fatalf("%d bumps waiting, want %d", len(c.dirtyBrokers), maxRequeuedBrokers)
	}
}
