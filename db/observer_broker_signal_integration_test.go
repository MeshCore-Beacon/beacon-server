// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package db

import (
	"reflect"
	"testing"
	"time"

	"github.com/MeshCore-Beacon/beacon-server/internal/ingest"
	"github.com/google/uuid"
)

func TestObserverBrokerSignalPostgres(t *testing.T) {
	ctx, pool, s := pollStore(t)
	key := pollKey(1)
	obs := pollObserver(t, ctx, s, key)
	node := uuid.New()
	if _, err := pool.Exec(ctx, `INSERT INTO nodes (id, public_key, node_type, name) VALUES ($1, $2, 2, 'poller')`, node, key); err != nil {
		t.Fatal(err)
	}
	read := func() (map[string]bool, bool, []string) {
		t.Helper()
		o, err := s.GetObserver(ctx, obs)
		if err != nil {
			t.Fatal(err)
		}
		flags := map[string]bool{}
		for _, b := range o.Brokers {
			flags[b.Name] = b.StripsSignal
		}
		p, err := s.GetNodePoller(ctx, node)
		if err != nil {
			t.Fatal(err)
		}
		return flags, p.SignalMissing, p.StrippingBrokers
	}
	want := func(name string, flags map[string]bool, missing bool, stripping []string) {
		t.Helper()
		gotFlags, gotMissing, gotStripping := read()
		if !reflect.DeepEqual(gotFlags, flags) || gotMissing != missing || !reflect.DeepEqual(gotStripping, stripping) {
			t.Fatalf("%s: %v %v %v, want %v %v %v", name, gotFlags, gotMissing, gotStripping, flags, missing, stripping)
		}
	}
	want("no brokers", map[string]bool{}, false, []string{})

	upsert := func(broker string, a ingest.BrokerActivity) {
		t.Helper()
		if err := s.UpsertObserverBroker(ctx, obs, broker, a); err != nil {
			t.Fatal(err)
		}
	}
	// Status and sent packets say nothing about signal.
	upsert("broker-b", ingest.BrokerSeen)
	upsert("broker-b", ingest.BrokerPacket)
	want("status and tx only", map[string]bool{"broker-b": false}, false, []string{})

	upsert("broker-b", ingest.BrokerReceived)
	want("one stripping broker", map[string]bool{"broker-b": true}, true, []string{"broker-b"})

	upsert("broker-a", ingest.BrokerSignal)
	upsert("broker-a", ingest.BrokerReceived) // a later packet without signal does not erase it
	want("one of each", map[string]bool{"broker-a": false, "broker-b": true}, false, []string{"broker-b"})

	upsert("broker-c", ingest.BrokerReceived)
	want("two stripping, one good", map[string]bool{"broker-a": false, "broker-b": true, "broker-c": true}, false, []string{"broker-b", "broker-c"})

	// The good broker's signal ages out of the window while it still delivers.
	if _, err := pool.Exec(ctx, `UPDATE observer_brokers SET last_signal_at = now() - interval '25 hours' WHERE broker_name = 'broker-a'`); err != nil {
		t.Fatal(err)
	}
	want("all stripping", map[string]bool{"broker-a": true, "broker-b": true, "broker-c": true}, true, []string{"broker-a", "broker-b", "broker-c"})

	// The batched flush carries both times, and a zero time changes nothing.
	now := time.Now()
	none := time.Time{}
	if err := s.TouchObserverBrokers(ctx, []uuid.UUID{obs, obs}, []string{"broker-a", "broker-b"},
		[]time.Time{now, now}, []time.Time{now, now}, []time.Time{now, none}, []time.Time{now, none}); err != nil {
		t.Fatal(err)
	}
	want("flush restores signal", map[string]bool{"broker-a": false, "broker-b": true, "broker-c": true}, false, []string{"broker-b", "broker-c"})

	// A broker that delivered nothing received for a day is not flagged and does not count.
	if _, err := pool.Exec(ctx, `UPDATE observer_brokers SET last_rx_at = now() - interval '25 hours' WHERE broker_name <> 'broker-a'`); err != nil {
		t.Fatal(err)
	}
	want("quiet brokers", map[string]bool{"broker-a": false, "broker-b": false, "broker-c": false}, false, []string{})

	// A write that lands late never moves a stored time backwards, and a status message leaves both alone.
	if _, err := pool.Exec(ctx, `UPDATE observer_brokers SET last_rx_at = now() + interval '1 hour', last_signal_at = now() + interval '2 hours' WHERE broker_name = 'broker-a'`); err != nil {
		t.Fatal(err)
	}
	upsert("broker-a", ingest.BrokerSignal)
	upsert("broker-a", ingest.BrokerSeen)
	var ahead bool
	if err := pool.QueryRow(ctx, `SELECT last_rx_at > now() + interval '59 minutes' AND last_signal_at > now() + interval '119 minutes' FROM observer_brokers WHERE broker_name = 'broker-a'`).Scan(&ahead); err != nil || !ahead {
		t.Fatal("an older upsert moved the signal times back", err)
	}
	old := time.Now().Add(-time.Hour)
	if err := s.TouchObserverBrokers(ctx, []uuid.UUID{obs}, []string{"broker-a"}, []time.Time{old}, []time.Time{old}, []time.Time{old}, []time.Time{old}); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, `SELECT last_rx_at > now() + interval '59 minutes' AND last_signal_at > now() + interval '119 minutes' FROM observer_brokers WHERE broker_name = 'broker-a'`).Scan(&ahead); err != nil || !ahead {
		t.Fatal("an older flush moved the signal times back", err)
	}
}
