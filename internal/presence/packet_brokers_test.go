// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package presence

import (
	"context"
	"errors"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/MeshCore-Beacon/beacon-server/internal/ingest"
)

type brokerStore struct {
	Store
	upserts []string            // broker of each write-through
	touched map[string][]string // hash -> brokers of each flush that named it
	fail    error
}

func (s *brokerStore) UpsertPacket(_ context.Context, p ingest.UpsertPacketParams) (bool, error) {
	s.upserts = append(s.upserts, p.Broker)
	return true, nil
}

func (s *brokerStore) TouchPackets(_ context.Context, hashes [][]byte, _ []time.Time, brokers []string) error {
	if s.fail != nil {
		return s.fail
	}
	for i, h := range hashes {
		s.touched[string(h)] = append(s.touched[string(h)], brokers[i])
	}
	return nil
}

func sortedCSV(s string) string {
	parts := strings.Split(s, ",")
	sort.Strings(parts)
	return strings.Join(parts, ",")
}

func TestPacketBrokersWriteThroughThenFlush(t *testing.T) {
	st := &brokerStore{touched: map[string][]string{}}
	c := New(st, time.Second, time.Hour)
	ctx := context.Background()
	deliver := func(hash, broker string) {
		t.Helper()
		if _, err := c.UpsertPacket(ctx, ingest.UpsertPacketParams{PacketHash: []byte(hash), Broker: broker}); err != nil {
			t.Fatal(err)
		}
	}
	// The first delivery writes through with its broker; a packet heard once never needs a flush for it.
	deliver("a", "letsmesh")
	if len(st.upserts) != 1 || st.upserts[0] != "letsmesh" {
		t.Fatalf("write-through: %v", st.upserts)
	}
	c.Flush(ctx)
	if len(st.touched) != 0 {
		t.Fatalf("nothing to flush after one delivery: %v", st.touched)
	}
	// Later deliveries are absorbed; each new broker is flushed once, a repeat of a known one adds nothing.
	deliver("a", "letsmesh")
	deliver("a", "meshmapper")
	deliver("a", "chicago_mqtt")
	deliver("a", "meshmapper")
	c.Flush(ctx)
	if got := st.touched["a"]; len(got) != 1 || sortedCSV(got[0]) != "chicago_mqtt,meshmapper" {
		t.Fatalf("first flush: %q", got)
	}
	deliver("a", "meshmapper")
	c.Flush(ctx)
	if got := st.touched["a"]; len(got) != 2 || got[1] != "" {
		t.Fatalf("a repeat flushes the time with no broker: %q", got)
	}
	if len(st.upserts) != 1 {
		t.Fatalf("suppressed deliveries wrote through: %v", st.upserts)
	}
}

func TestPacketBrokersSurviveAFailedFlush(t *testing.T) {
	st := &brokerStore{touched: map[string][]string{}}
	c := New(st, time.Second, time.Hour)
	ctx := context.Background()
	for _, b := range []string{"letsmesh", "meshmapper"} {
		if _, err := c.UpsertPacket(ctx, ingest.UpsertPacketParams{PacketHash: []byte("a"), Broker: b}); err != nil {
			t.Fatal(err)
		}
	}
	st.fail = errors.New("database away")
	c.Flush(ctx)
	st.fail = nil
	// A broker heard while the failed batch was out joins it.
	if _, err := c.UpsertPacket(ctx, ingest.UpsertPacketParams{PacketHash: []byte("a"), Broker: "chicago_mqtt"}); err != nil {
		t.Fatal(err)
	}
	c.Flush(ctx)
	if got := st.touched["a"]; len(got) != 1 || sortedCSV(got[0]) != "chicago_mqtt,meshmapper" {
		t.Fatalf("after the retry: %q", got)
	}
}

// Once a quiet packet is forgotten its next delivery writes through again, broker included.
func TestPacketBrokersForgottenWithThePacket(t *testing.T) {
	st := &brokerStore{touched: map[string][]string{}}
	c := New(st, time.Second, time.Minute)
	now := time.Now()
	c.now = func() time.Time { return now }
	ctx := context.Background()
	if _, err := c.UpsertPacket(ctx, ingest.UpsertPacketParams{PacketHash: []byte("a"), Broker: "letsmesh"}); err != nil {
		t.Fatal(err)
	}
	now = now.Add(2 * time.Minute)
	c.Flush(ctx)
	if _, err := c.UpsertPacket(ctx, ingest.UpsertPacketParams{PacketHash: []byte("a"), Broker: "letsmesh"}); err != nil {
		t.Fatal(err)
	}
	if len(st.upserts) != 2 || len(c.packetBrokers["a"]) != 1 {
		t.Fatalf("upserts %v, remembered %v", st.upserts, c.packetBrokers["a"])
	}
}

func TestPacketBrokerRetryAtCapacity(t *testing.T) {
	c := New(nil, time.Second, time.Hour)
	now := time.Now()
	for i := range maxRequeuedPacketBrokers {
		c.newPacketBrokers[strconv.Itoa(i)] = []string{"current"}
	}
	c.dirtyPackets["0"] = now
	c.dirtyPackets["1"] = now.Add(-time.Minute)
	c.requeuePacketBrokers(
		map[string]time.Time{"0": now.Add(-time.Minute), "1": now, "extra": now},
		map[string][]string{"0": {"current", "retry"}, "1": {"retry"}, "extra": {"other"}},
	)
	for _, hash := range []string{"0", "1"} {
		if got := sortedCSV(strings.Join(c.newPacketBrokers[hash], ",")); got != "current,retry" {
			t.Errorf("packet %s brokers = %q, want current,retry", hash, got)
		}
		if !c.dirtyPackets[hash].Equal(now) {
			t.Errorf("packet %s lost its latest timestamp", hash)
		}
	}
	if len(c.newPacketBrokers) != maxRequeuedPacketBrokers || len(c.dirtyPackets) != 2 {
		t.Fatal("retry of an extra key grew the batch")
	}
}
