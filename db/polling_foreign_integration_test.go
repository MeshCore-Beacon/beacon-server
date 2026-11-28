// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package db

import (
	"testing"
	"time"

	"github.com/MeshCore-Beacon/beacon-server/internal/polling"
)

func TestPollingForeignClaimsPostgres(t *testing.T) {
	ctx, pool, s := pollStore(t)
	obs, target := pollKey(1), pollKey(0xA)
	id := pollObserver(t, ctx, s, obs)
	now := time.Now().UTC().Truncate(time.Second)
	askedAt := func(k []byte) *time.Time {
		t.Helper()
		var at *time.Time
		if err := pool.QueryRow(ctx, `SELECT max(asked_at) FROM polling_asks WHERE observer_public_key = $1`, k).Scan(&at); err != nil {
			t.Fatal(err)
		}
		return at
	}

	// A key that is not an observer here records nothing.
	if ok, err := s.RecordPollingAsk(ctx, pollKey(7), now); err != nil || ok || askedAt(pollKey(7)) != nil {
		t.Fatal("stranger", ok, err)
	}

	claim := func(at time.Time) {
		t.Helper()
		c := pollClaim(obs, at, 0xA)
		c.AcceptsRequests, c.RequestSlots, c.PollHost = true, 2, "other.example.com"
		c.MayBeForeign, c.AskedAfter = true, at.Add(-polling.AskWindow)
		if ok, err := s.ReplacePollingClaim(ctx, c, id, at); err != nil || !ok {
			t.Fatal(ok, err)
		}
	}
	claim(now)
	// Zero-hop advert evidence, which a request candidate needs.
	if _, err := pool.Exec(ctx, `WITH p AS (
INSERT INTO packets(packet_hash,payload_type,payload_version,route_type,origin_pubkey,raw_payload,raw_header,first_heard_at,last_heard_at)
VALUES (decode(md5('foreign'),'hex'),4,0,1,$1,'\x00','\x00',$2,$2) RETURNING packet_hash)
INSERT INTO packet_observations(packet_hash,observer_id,iata,heard_at,path_length_byte,hash_size,hop_count,payload_type,rssi,snr)
SELECT packet_hash,$3,'YVR',$2,0,1,0,4,-90,6 FROM p`, target, now, id); err != nil {
		t.Fatal(err)
	}
	after := now.Add(-time.Hour)
	foreign := func() bool {
		t.Helper()
		cs, err := s.ListPollingCandidates(ctx, target, after, after)
		if err != nil || len(cs) != 1 {
			t.Fatal(len(cs), err)
		}
		return cs[0].Foreign
	}
	requestCands := func() int {
		t.Helper()
		cs, err := listRequestCandidates(ctx, s.q, target, after, after)
		if err != nil {
			t.Fatal(err)
		}
		return len(cs)
	}
	if !foreign() || requestCands() != 0 {
		t.Fatal("a claim from an observer that never asked is foreign and takes no request")
	}

	// Asking clears the mark on the stored claim, and the next claim keeps it clear.
	if ok, err := s.RecordPollingAsk(ctx, obs, now); err != nil || !ok {
		t.Fatal("ask", ok, err)
	}
	if at := askedAt(obs); at == nil || !at.Equal(now) {
		t.Fatal("asked at", at)
	}
	if foreign() || requestCands() != 1 {
		t.Fatal("an observer that asked follows this server")
	}
	claim(now.Add(time.Minute))
	if foreign() {
		t.Fatal("a claim after a recent ask is not foreign")
	}
	// An older ask never moves the time back.
	if _, err := s.RecordPollingAsk(ctx, obs, now.Add(-time.Hour)); err != nil {
		t.Fatal(err)
	}
	if at := askedAt(obs); at == nil || !at.Equal(now) {
		t.Fatal("ask moved back", at)
	}
	// Once the ask is older than the window the next claim is foreign again.
	after = now
	claim(now.Add(polling.AskWindow + 2*time.Minute))
	if !foreign() {
		t.Fatal("an old ask no longer counts")
	}

	// Cleanup drops asks as old as the claims it drops.
	if err := s.DeleteExpiredPolling(ctx, now.Add(time.Minute), now.Add(-polling.ReadingMaxAge)); err != nil {
		t.Fatal(err)
	}
	if askedAt(obs) != nil {
		t.Fatal("old ask kept")
	}
}
