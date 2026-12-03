// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package db

import (
	"sync"
	"testing"
	"time"

	"github.com/MeshCore-Beacon/beacon-server/internal/ingest"
)

func TestObservationSignalNullAndZeroPostgres(t *testing.T) {
	f := newPsFixture(t)
	for i := range 2 {
		o := psObs(f.psPacket(i), 1, "AAA", psT0)
		o.RSSI, o.SNR = nil, nil
		if i == 1 {
			r, s := int16(0), float32(0)
			o.RSSI, o.SNR = &r, &s
		}
		if _, _, err := f.store.InsertObservation(f.ctx, o); err != nil {
			t.Fatal(err)
		}
		var r *int16
		var s *float32
		if err := f.pool.QueryRow(f.ctx, "SELECT rssi,snr FROM packet_observations WHERE packet_hash=$1", o.PacketHash).Scan(&r, &s); err != nil {
			t.Fatal(err)
		}
		if i == 0 && (r != nil || s != nil) {
			t.Fatal("missing signal became a measurement")
		}
		if i == 1 && (r == nil || s == nil || *r != 0 || *s != 0) {
			t.Fatal("measured zero was lost")
		}
	}
}

// A broker that strips the signal fields can deliver its copy of a hearing first. The copy that has them fills
// what the stored row lacks and changes nothing else.
func TestObservationSignalFillPostgres(t *testing.T) {
	f := newPsFixture(t)
	i16 := func(v int16) *int16 { return &v }
	f32 := func(v float32) *float32 { return &v }
	type sig struct {
		rssi *int16
		snr  *float32
	}
	same := func(a, b sig) bool {
		return (a.rssi == nil) == (b.rssi == nil) && (a.snr == nil) == (b.snr == nil) &&
			(a.rssi == nil || *a.rssi == *b.rssi) && (a.snr == nil || *a.snr == *b.snr)
	}
	cases := []struct {
		name          string
		first, second sig
		otherPath     bool
		want          sig
	}{
		{"stripped then full", sig{}, sig{i16(-84), f32(10)}, false, sig{i16(-84), f32(10)}},
		{"full then stripped", sig{i16(-84), f32(10)}, sig{}, false, sig{i16(-84), f32(10)}},
		{"stored values are kept", sig{i16(-84), f32(10)}, sig{i16(-70), f32(3)}, false, sig{i16(-84), f32(10)}},
		{"only the missing field is filled", sig{i16(-84), nil}, sig{i16(-70), f32(3)}, false, sig{i16(-84), f32(3)}},
		{"measured zero is kept", sig{i16(0), f32(0)}, sig{i16(-70), f32(3)}, false, sig{i16(0), f32(0)}},
		{"another path is another hearing", sig{}, sig{i16(-84), f32(10)}, true, sig{}},
	}
	for i, c := range cases {
		first := psObs(f.psPacket(i), 1, "AAA", psT0)
		first.RSSI, first.SNR = c.first.rssi, c.first.snr
		if inserted, _, err := f.store.InsertObservation(f.ctx, first); err != nil || !inserted {
			t.Fatalf("%s: first copy: inserted %v, %v", c.name, inserted, err)
		}
		second := first
		second.RSSI, second.SNR = c.second.rssi, c.second.snr
		second.SourceBroker, second.HeardAt = "other", psT0.Add(time.Second)
		if c.otherPath {
			second.PathBytes = []byte{0xEE}
		}
		inserted, count, err := f.store.InsertObservation(f.ctx, second)
		if err != nil || inserted || count != 1 {
			t.Fatalf("%s: second copy: inserted %v, count %d, %v", c.name, inserted, count, err)
		}
		var got sig
		var broker string
		var heardAt time.Time
		var rows int
		if err := f.pool.QueryRow(f.ctx, `SELECT rssi, snr, source_broker, heard_at, count(*) OVER ()
FROM packet_observations WHERE packet_hash = $1`, first.PacketHash).Scan(&got.rssi, &got.snr, &broker, &heardAt, &rows); err != nil {
			t.Fatal(err)
		}
		if !same(got, c.want) {
			t.Errorf("%s: stored signal is not what the rule keeps", c.name)
		}
		if broker != "test" || !heardAt.Equal(psT0) || rows != 1 {
			t.Errorf("%s: the stored row changed beyond its signal: broker %q, heard %v, rows %d", c.name, broker, heardAt, rows)
		}
	}
}

// The two copies of a hearing arrive through different brokers at the same moment. Whichever is stored, the
// row ends with the signal.
func TestObservationSignalFillRacePostgres(t *testing.T) {
	f := newPsFixture(t)
	const packets = 60
	rssi, snr := int16(-84), float32(10)
	var wg sync.WaitGroup
	errs := make(chan error, 2*packets)
	for i := range packets {
		full := psObs(f.psPacket(i), 1, "AAA", psT0)
		full.RSSI, full.SNR = &rssi, &snr
		stripped := full
		stripped.RSSI, stripped.SNR, stripped.SourceBroker = nil, nil, "stripping"
		for _, o := range []ingest.InsertObservationParams{stripped, full} {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if _, _, err := f.store.InsertObservation(f.ctx, o); err != nil {
					errs <- err
				}
			}()
		}
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	var rows, signalled, strippedFirst int
	if err := f.pool.QueryRow(f.ctx, `SELECT count(*), count(*) FILTER (WHERE rssi = -84 AND snr = 10),
count(*) FILTER (WHERE source_broker = 'stripping') FROM packet_observations`).Scan(&rows, &signalled, &strippedFirst); err != nil {
		t.Fatal(err)
	}
	if rows != packets || signalled != packets {
		t.Fatalf("%d rows, %d with the signal, want %d of each (%d stored from the stripping broker)", rows, signalled, packets, strippedFirst)
	}
	t.Logf("%d of %d rows were stored from the stripping broker's copy", strippedFirst, packets)
}
