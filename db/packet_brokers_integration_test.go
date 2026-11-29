// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package db

import (
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/MeshCore-Beacon/beacon-server/internal/ingest"
)

func TestPacketBrokersPostgres(t *testing.T) {
	ctx, pool, s := pollStore(t)
	hash := pollKey(0x51)[:16]
	up := func(broker string) {
		t.Helper()
		if _, err := s.UpsertPacket(ctx, ingest.UpsertPacketParams{PacketHash: hash, PayloadType: 4, RawHeader: []byte{0}, RawPayload: []byte{0}, Broker: broker}); err != nil {
			t.Fatal(err)
		}
	}
	brokers := func() []string {
		t.Helper()
		p, err := s.GetPacket(ctx, hash)
		if err != nil {
			t.Fatal(err)
		}
		return p.Brokers
	}
	up("meshmapper")
	up("meshmapper")
	up("")
	up("letsmesh")
	if got := brokers(); !reflect.DeepEqual(got, []string{"letsmesh", "meshmapper"}) {
		t.Fatalf("write-through: %v", got)
	}
	// A flush merges into the stored set: known names add nothing, "" adds nothing, new ones join it.
	now := time.Now()
	if err := s.TouchPackets(ctx, [][]byte{hash}, []time.Time{now}, []string{"meshmapper,chicago_mqtt"}); err != nil {
		t.Fatal(err)
	}
	if err := s.TouchPackets(ctx, [][]byte{hash}, []time.Time{now}, []string{""}); err != nil {
		t.Fatal(err)
	}
	if got := brokers(); !reflect.DeepEqual(got, []string{"chicago_mqtt", "letsmesh", "meshmapper"}) {
		t.Fatalf("after the flush: %v", got)
	}
	// A packet stored before brokers were recorded has an empty list, not null.
	old := pollKey(0x52)[:16]
	if _, err := pool.Exec(ctx, `INSERT INTO packets(packet_hash,payload_type,payload_version,route_type,raw_payload,raw_header,first_heard_at,last_heard_at)
VALUES ($1,4,0,1,'\x00','\x00',now(),now())`, old); err != nil {
		t.Fatal(err)
	}
	p, err := s.GetPacket(ctx, old)
	if err != nil || p.Brokers == nil || len(p.Brokers) != 0 {
		t.Fatalf("old packet: %v %v", p.Brokers, err)
	}
	// The set only ever grows: a flush that adds a name sorting first keeps every name already there.
	for i := range 40 {
		up("n" + string(rune('a'+i%26)) + string(rune('a'+i/26)))
	}
	before := brokers()
	if err := s.TouchPackets(ctx, [][]byte{hash}, []time.Time{now}, []string{"aaa"}); err != nil {
		t.Fatal(err)
	}
	after := brokers()
	if len(before) != 43 || len(after) != 44 || after[0] != "aaa" {
		t.Fatalf("before %d, after %d (%v)", len(before), len(after), after[:2])
	}
	for _, name := range before {
		if !slices.Contains(after, name) {
			t.Fatalf("the flush dropped %q", name)
		}
	}
}

func TestObserverBrokersLastThirtyDaysPostgres(t *testing.T) {
	ctx, pool, s := pollStore(t)
	o1, o2 := pollObserver(t, ctx, s, pollKey(1)), pollObserver(t, ctx, s, pollKey(2))
	for _, r := range []struct {
		id   any
		name string
		days int
	}{{o1, "letsmesh", 0}, {o1, "mqtt1", 45}, {o2, "meshmapper", 29}, {o2, "mqtt1", 31}} {
		if _, err := pool.Exec(ctx, `INSERT INTO observer_brokers (observer_id, broker_name, last_seen) VALUES ($1, $2, now() - make_interval(days => $3))`,
			r.id, r.name, r.days); err != nil {
			t.Fatal(err)
		}
	}
	names, err := s.ListObserverBrokerNames(ctx)
	if err != nil || !reflect.DeepEqual(names, []string{"letsmesh", "meshmapper"}) {
		t.Fatalf("names: %v %v", names, err)
	}
	obs, err := s.GetObserver(ctx, o1)
	if err != nil || len(obs.Brokers) != 1 || obs.Brokers[0].Name != "letsmesh" {
		t.Fatalf("observer brokers: %+v %v", obs, err)
	}
	// With none seen recently the list is empty, not null.
	if _, err := pool.Exec(ctx, `UPDATE observer_brokers SET last_seen = now() - interval '60 days'`); err != nil {
		t.Fatal(err)
	}
	if names, err = s.ListObserverBrokerNames(ctx); err != nil || names == nil || len(names) != 0 {
		t.Fatalf("no recent names: %v %v", names, err)
	}
}
