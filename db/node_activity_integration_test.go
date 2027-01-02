// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package db

import (
	"encoding/json"
	"errors"
	"math/rand/v2"
	"testing"
	"time"

	sqlc "github.com/MeshCore-Beacon/beacon-server/db/sqlc"
	"github.com/MeshCore-Beacon/beacon-server/internal/api"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// Rolled hours plus the raw tail must give a node's chart exactly what counting its raw rows gives.
func TestNodeActivityMatchesRawPostgres(t *testing.T) {
	ctx, tx := retentionTx(t)
	applyBaseline(t, ctx, tx)
	nodeA, nodeB := uuid.MustParse("00000000-0000-0000-0000-0000000000a1"), uuid.MustParse("00000000-0000-0000-0000-0000000000b1")
	if _, err := tx.Exec(ctx, `INSERT INTO observers(id,public_key,display_name) VALUES ('00000000-0000-0000-0000-000000000001','\x01','obs');
 INSERT INTO nodes(id,public_key,node_type,name) VALUES ('00000000-0000-0000-0000-0000000000a1','\xa1',2,'a'),
  ('00000000-0000-0000-0000-0000000000b1','\xb1',2,'b'), ('00000000-0000-0000-0000-0000000000c1','\xc1',2,'quiet')`); err != nil {
		t.Fatal(err)
	}
	// The store reads the clock once, here: at is its now, and the newest rows are heard a millisecond before it,
	// in the same hour, so a run that crosses an hour boundary sees the same windows.
	at := time.Now().UTC().Truncate(time.Microsecond)
	if at.Sub(at.Truncate(time.Hour)) < time.Millisecond {
		at = at.Add(2 * time.Millisecond)
	}
	now := at.Add(-time.Millisecond)
	rng := rand.New(rand.NewPCG(3, 7))
	hear := func(origin []byte, first, heard time.Time) {
		t.Helper()
		rssi, snr := int16(-40-rng.IntN(80)), float32(rng.IntN(140)-80)/4
		if rng.IntN(8) == 0 {
			rssi, snr = 0, 0 // no signal reported
		}
		if _, err := tx.Exec(ctx, `WITH packet AS (
 INSERT INTO packets(packet_hash,payload_type,payload_version,route_type,origin_pubkey,raw_payload,raw_header,first_heard_at,last_heard_at)
 VALUES (decode(md5(gen_random_uuid()::text),'hex'),4,0,1,$1,'\x00','\x00',$2,$3) RETURNING packet_hash
 ) INSERT INTO packet_observations(packet_hash,observer_id,iata,heard_at,path_length_byte,hash_size,hop_count,payload_type,rssi,snr)
 SELECT packet_hash,'00000000-0000-0000-0000-000000000001','YVR',$3,0,1,$4,4,$5,$6 FROM packet`,
			origin, first, heard, int16(rng.IntN(6)), rssi, snr); err != nil {
			t.Fatal(err)
		}
	}
	for range 600 {
		at := now.Add(-time.Duration(rng.Int64N(int64(40 * time.Hour)))).Truncate(time.Microsecond)
		// Stored up to 30 minutes either side of when it was heard, as ingest's clamp allows.
		first := at.Add(time.Duration(rng.Int64N(int64(time.Hour))) - 30*time.Minute)
		hear([][]byte{{0xa1}, {0xb1}, nil}[rng.IntN(3)], first, at)
	}
	hear([]byte{0xa1}, now.Add(-5*time.Hour), now.Add(-10*time.Minute)) // a late repeat of an older packet
	hear([]byte{0xa1}, now.Add(-30*time.Hour), now.Add(-5*time.Minute)) // retained packet heard by a new observer much later
	for _, origin := range [][]byte{{0xa1}, {0xb1}} {
		hear(origin, now.Truncate(time.Microsecond), now.Truncate(time.Microsecond)) // inside even the shortest window
	}

	store := &Store{q: sqlc.New(tx)}
	type oracleRow struct {
		T                               time.Time
		N, SnrN, RssiSum, RssiN, HopSum int64
		SnrSum                          float64
	}
	// expected is the response's points and summary counted from raw rows heard in [since, until).
	expected := func(pubkey []byte, since, until time.Time) ([]api.NodeActivityPoint, api.NodeActivitySummary) {
		t.Helper()
		rows, err := tx.Query(ctx, `SELECT date_trunc('hour', po.heard_at, 'UTC'), count(*),
  count(po.snr) FILTER (WHERE NOT (COALESCE(po.rssi, 0) = 0 AND COALESCE(po.snr, 0) = 0)),
  COALESCE(sum(po.rssi) FILTER (WHERE NOT (COALESCE(po.rssi, 0) = 0 AND COALESCE(po.snr, 0) = 0)), 0)::bigint,
  count(po.rssi) FILTER (WHERE NOT (COALESCE(po.rssi, 0) = 0 AND COALESCE(po.snr, 0) = 0)),
  sum(po.hop_count)::bigint,
  COALESCE(sum(po.snr::double precision) FILTER (WHERE NOT (COALESCE(po.rssi, 0) = 0 AND COALESCE(po.snr, 0) = 0)), 0)
 FROM packet_observations po JOIN packets p ON p.packet_hash = po.packet_hash
 WHERE p.origin_pubkey = $1 AND po.heard_at >= $2 AND po.heard_at < $3 GROUP BY 1 ORDER BY 1`, pubkey, since, until)
		if err != nil {
			t.Fatal(err)
		}
		hours, err := pgx.CollectRows(rows, pgx.RowToStructByPos[oracleRow])
		if err != nil {
			t.Fatal(err)
		}
		var total nodeActivitySums
		points := make([]api.NodeActivityPoint, 0, len(hours))
		for _, h := range hours {
			b := nodeActivitySums{h.N, h.SnrN, h.RssiSum, h.RssiN, h.HopSum, h.N, h.SnrSum}
			p := api.NodeActivityPoint{T: h.T.UnixMilli(), Observations: h.N}
			p.SNRAvg, p.RSSIAvg, p.HopAvg = b.averages()
			points = append(points, p)
			total = nodeActivitySums{total.observations + h.N, total.snrN + h.SnrN, total.rssiSum + h.RssiSum,
				total.rssiN + h.RssiN, total.hopSum + h.HopSum, total.hopN + h.N, total.snrSum + h.SnrSum}
		}
		summary := api.NodeActivitySummary{Observations: total.observations}
		summary.SNRAvg, summary.RSSIAvg, summary.HopAvg = total.averages()
		return points, summary
	}
	// SNR comes in quarter dB, so its sums are exact in any order.
	text := func(v any) string {
		b, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	exact := false // whether check reads the exact window
	check := func(label string, node uuid.UUID, pubkey []byte, window time.Duration, covered func(a *api.NodeActivity) time.Time) *api.NodeActivity {
		t.Helper()
		a, err := store.nodeActivityAt(ctx, node, window, at, exact)
		if err != nil {
			t.Fatal(err)
		}
		if exact {
			var packets int64
			if err := tx.QueryRow(ctx, `SELECT count(DISTINCT po.packet_hash) FROM packet_observations po JOIN packets p ON p.packet_hash = po.packet_hash
				WHERE p.origin_pubkey = $1 AND po.heard_at >= $2 AND po.heard_at < $3`, pubkey, time.UnixMilli(a.WindowStart), at).Scan(&packets); err != nil {
				t.Fatal(err)
			}
			if a.Summary.DistinctPackets == nil || *a.Summary.DistinctPackets != packets || a.WindowStart != at.Add(-window).UnixMilli() {
				t.Fatalf("%s: %v packets from %d, raw %d", label, a.Summary.DistinctPackets, a.WindowStart, packets)
			}
			a.Summary.DistinctPackets, a.Summary.LastHeardAt = nil, nil // the rest is held against the raw rows
		}
		points, summary := expected(pubkey, covered(a), time.UnixMilli(a.WindowEnd).Add(time.Millisecond))
		if got, want := text(a.Points), text(points); got != want {
			t.Fatalf("%s points:\n%s\nraw:\n%s", label, got, want)
		}
		if got, want := text(a.Summary), text(summary); got != want {
			t.Fatalf("%s summary: %s, raw %s", label, got, want)
		}
		if len(a.Points) == 0 {
			t.Fatalf("%s: empty fixture", label)
		}
		return a
	}
	windowStart := func(a *api.NodeActivity) time.Time { return time.UnixMilli(a.WindowStart) }

	// Nothing rolled yet: only the raw tail, the last 24 hours, is covered.
	a := check("unrolled", nodeA, []byte{0xa1}, 48*time.Hour, func(a *api.NodeActivity) time.Time { return time.UnixMilli(*a.RawFrom) })
	if a.RolledUntil != nil || *a.RawFrom != a.WindowEnd-(24*time.Hour).Milliseconds() {
		t.Fatalf("unrolled: rolledUntil %v rawFrom %d windowEnd %d", a.RolledUntil, *a.RawFrom, a.WindowEnd)
	}

	// Roll every eligible hour; the rest stays a raw tail.
	if _, err := tx.Exec(ctx, `INSERT INTO analytics_rollup_hours (hour, status)
		SELECT h, 'missing' FROM generate_series(date_trunc('hour', $1::timestamptz - INTERVAL '41 hours', 'UTC'),
		  date_trunc('hour', $1::timestamptz - INTERVAL '95 minutes', 'UTC'), INTERVAL '1 hour') h`, at); err != nil {
		t.Fatal(err)
	}
	rows, err := tx.Query(ctx, "SELECT hour FROM analytics_rollup_hours ORDER BY hour")
	if err != nil {
		t.Fatal(err)
	}
	hours, err := pgx.CollectRows(rows, pgx.RowTo[time.Time])
	if err != nil {
		t.Fatal(err)
	}
	for _, h := range hours {
		if outcome, _, err := rollHour(ctx, tx, h); err != nil || outcome != RollComplete {
			t.Fatalf("roll %s: outcome %d err %v", h, outcome, err)
		}
	}
	for _, window := range []time.Duration{48 * time.Hour, 24 * time.Hour, 6 * time.Hour, time.Hour, 90 * time.Minute} {
		a = check("rolled a "+window.String(), nodeA, []byte{0xa1}, window, windowStart)
		check("rolled b "+window.String(), nodeB, []byte{0xb1}, window, windowStart)
	}
	// The exact window adds its first part-hour from raw rows, and must not count any hour twice.
	exact = true
	for _, window := range []time.Duration{36 * time.Hour, 24 * time.Hour, 6 * time.Hour, time.Hour, 90 * time.Minute} {
		check("exact a "+window.String(), nodeA, []byte{0xa1}, window, windowStart)
		check("exact b "+window.String(), nodeB, []byte{0xb1}, window, windowStart)
	}
	exact = false
	if a.RolledUntil == nil || *a.RolledUntil != *a.RawFrom || *a.RolledUntil != hours[len(hours)-1].Add(time.Hour).UnixMilli() {
		t.Fatalf("rolled: rolledUntil %v rawFrom %v", a.RolledUntil, a.RawFrom)
	}
	if a.WindowStart%time.Hour.Milliseconds() != 0 || a.WindowStart < a.WindowEnd-(90*time.Minute).Milliseconds() {
		t.Fatalf("window start %d is not the first whole hour inside 90m of %d", a.WindowStart, a.WindowEnd)
	}
	var latestHash string
	var latestHeard time.Time
	if err := tx.QueryRow(ctx, `SELECT encode(packet_hash, 'hex'), GREATEST(first_heard_at, last_heard_at) FROM packets WHERE origin_pubkey = '\xa1'
		ORDER BY first_heard_at DESC LIMIT 1`).Scan(&latestHash, &latestHeard); err != nil {
		t.Fatal(err)
	}
	if a.Latest == nil || a.Latest.PacketHash != latestHash || a.Latest.HeardAt != latestHeard.UnixMilli() {
		t.Fatalf("latest %+v, want %s at %d", a.Latest, latestHash, latestHeard.UnixMilli())
	}

	// The tail reads raw rows and the rest does not: delete them all and only the tail's are lost.
	rolledUntil := time.UnixMilli(*a.RolledUntil)
	before := check("before deleting", nodeA, []byte{0xa1}, 48*time.Hour, windowStart).Summary.Observations
	var tailGone int64
	if err := tx.QueryRow(ctx, `WITH gone AS (DELETE FROM packet_observations po USING packets p
		WHERE p.packet_hash = po.packet_hash AND p.origin_pubkey = '\xa1' RETURNING po.heard_at)
		SELECT count(*) FILTER (WHERE heard_at >= $1) FROM gone`, rolledUntil).Scan(&tailGone); err != nil {
		t.Fatal(err)
	}
	rolledOnly, err := store.nodeActivityAt(ctx, nodeA, 48*time.Hour, at, false)
	if err != nil {
		t.Fatal(err)
	}
	if tailGone < 2 || tailGone == before || rolledOnly.Summary.Observations != before-tailGone {
		t.Fatalf("after deleting the raw rows, %d in the tail: %d observations, had %d", tailGone, rolledOnly.Summary.Observations, before)
	}

	quiet, err := store.nodeActivityAt(ctx, uuid.MustParse("00000000-0000-0000-0000-0000000000c1"), 24*time.Hour, at, false)
	if err != nil || quiet.Points == nil || len(quiet.Points) != 0 || quiet.Latest != nil || quiet.Summary != (api.NodeActivitySummary{}) {
		t.Fatalf("quiet node: %+v, %v", quiet, err)
	}
	if _, err := store.nodeActivityAt(ctx, uuid.New(), 24*time.Hour, at, false); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("unknown node: %v, want pgx.ErrNoRows", err)
	}
}

// An hour asked for at 12:37:01 is [11:37:01, 12:37:01), not the part of it that fits whole hours.
func TestNodeActivityExactWindowPostgres(t *testing.T) {
	ctx, tx := retentionTx(t)
	applyBaseline(t, ctx, tx)
	node := uuid.MustParse("00000000-0000-0000-0000-0000000000a1")
	day := time.Date(2026, 7, 1, 0, 0, 0, 0, time.UTC)
	at := func(h, m, s int) time.Time {
		return day.Add(time.Duration(h)*time.Hour + time.Duration(m)*time.Minute + time.Duration(s)*time.Second)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO nodes(id,public_key,node_type,name) VALUES ('00000000-0000-0000-0000-0000000000a1','\xa1',2,'a')`); err != nil {
		t.Fatal(err)
	}
	// hear stores one packet, heard by a new observer at each time.
	observers := 0
	hear := func(hash byte, times ...time.Time) {
		t.Helper()
		if _, err := tx.Exec(ctx, `INSERT INTO packets(packet_hash,payload_type,payload_version,route_type,origin_pubkey,raw_payload,raw_header,first_heard_at,last_heard_at)
			VALUES ($1,4,0,1,'\xa1','\x00','\x00',$2,$3)`, []byte{hash}, times[0], times[len(times)-1]); err != nil {
			t.Fatal(err)
		}
		for _, heard := range times {
			observers++
			id := uuid.UUID{1, byte(observers)}
			if _, err := tx.Exec(ctx, `INSERT INTO observers(id,public_key) VALUES ($1,$2)`, id, id[:]); err != nil {
				t.Fatal(err)
			}
			if _, err := tx.Exec(ctx, `INSERT INTO packet_observations(packet_hash,observer_id,iata,heard_at,path_length_byte,hash_size,hop_count,payload_type,rssi,snr)
				VALUES ($1,$2,'YVR',$3,0,1,0,4,-80,5)`, []byte{hash}, id, heard); err != nil {
				t.Fatal(err)
			}
		}
	}
	now := at(12, 37, 1)
	hear(0x01, at(11, 37, 1).Add(-time.Microsecond)) // just before the window
	hear(0x03, now)                                  // the end is not in it
	times := []time.Time{at(11, 37, 1)}              // the start is
	for range 17 {
		times = append(times, at(11, 45, 0))
	}
	last := at(12, 10, 0)
	hear(0x02, append(times, last)...)

	store := &Store{q: sqlc.New(tx)}
	look := func(window time.Duration, now time.Time) *api.NodeActivity {
		t.Helper()
		a, err := store.nodeActivityAt(ctx, node, window, now, true)
		if err != nil {
			t.Fatal(err)
		}
		return a
	}
	packets := func(a *api.NodeActivity) int64 {
		if a.Summary.DistinctPackets == nil {
			return -1
		}
		return *a.Summary.DistinctPackets
	}
	hour := func(label string) {
		t.Helper()
		a := look(time.Hour, now)
		if a.Summary.Observations != 19 || packets(a) != 1 || a.WindowStart != at(11, 37, 1).UnixMilli() || a.WindowEnd != now.UnixMilli() || a.RequestedStart != nil {
			t.Errorf("%s: %+v, %d packets, %d to %d", label, a.Summary, packets(a), a.WindowStart, a.WindowEnd)
		}
		if a.Summary.LastHeardAt == nil || *a.Summary.LastHeardAt != last.UnixMilli() {
			t.Errorf("%s: last heard %v", label, a.Summary.LastHeardAt)
		}
		// The newest packet at all is another one, heard after the window's last.
		if a.Latest == nil || a.Latest.PacketHash != "03" {
			t.Errorf("%s: latest %+v", label, a.Latest)
		}
	}
	hour("raw")
	if a := look(24*time.Hour, now); a.Summary.Observations != 20 || packets(a) != 2 {
		t.Errorf("24h: %+v, %d packets", a.Summary, packets(a))
	}
	if a := look(time.Hour, at(12, 0, 0)); a.Summary.Observations != 19 || a.WindowStart != at(11, 0, 0).UnixMilli() {
		t.Errorf("on the hour: %+v from %d", a.Summary, a.WindowStart)
	}

	// Rolled hours are not read raw as well, and the part-hour before them still is.
	if _, err := tx.Exec(ctx, `INSERT INTO analytics_rollup_hours (hour, status) VALUES ($1, 'missing')`, at(11, 0, 0)); err != nil {
		t.Fatal(err)
	}
	if outcome, _, err := rollHour(ctx, tx, at(11, 0, 0)); err != nil || outcome != RollComplete {
		t.Fatalf("roll: %v %v", outcome, err)
	}
	hour("rolled")

	// Once retention has passed the start, the part-hour cannot be counted: the window shrinks and says so.
	if _, err := tx.Exec(ctx, `UPDATE analytics_raw_state SET raw_deleted_before = $1`, at(11, 20, 0)); err != nil {
		t.Fatal(err)
	}
	a := look(time.Hour, now)
	if a.RequestedStart == nil || *a.RequestedStart != at(11, 37, 1).UnixMilli() || a.WindowStart != at(12, 0, 0).UnixMilli() || a.Summary.Observations != 1 || packets(a) != 1 {
		t.Errorf("pruned: %+v from %d, asked from %v, %d packets", a.Summary, a.WindowStart, a.RequestedStart, packets(a))
	}
	// A window that starts on a rolled hour still counts hearings, but not packets: their hashes are gone.
	if a := look(time.Hour, at(12, 0, 0)); a.Summary.Observations != 19 || a.Summary.DistinctPackets != nil || a.RequestedStart != nil {
		t.Errorf("rolled and pruned: %+v", a.Summary)
	}
}
