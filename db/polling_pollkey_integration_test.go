// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package db

import (
	"context"
	"encoding/hex"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/MeshCore-Beacon/beacon-server/internal/polling"
)

func storedPollKey(t *testing.T, ctx context.Context, pool *pgxpool.Pool, obs []byte) (string, bool) {
	t.Helper()
	var key []byte
	var verified bool
	if err := pool.QueryRow(ctx, `SELECT poll_key, verified FROM observer_poll_keys WHERE observer_public_key = $1`, obs).Scan(&key, &verified); err != nil {
		t.Fatal(err)
	}
	return hex.EncodeToString(key), verified
}

func TestPollKeyBindingPostgres(t *testing.T) {
	ctx, pool, s := pollStore(t)
	obs, a, b := pollKey(1), pollKey(0x51), pollKey(0x52)
	id := pollObserver(t, ctx, s, obs)
	now := time.Now().UTC().Truncate(time.Second)
	signed := func(target byte, at time.Time, key []byte, access, mode string) polling.Reading {
		r := pollReading(obs, target, "telemetry", at, nil)
		r.Signed, r.PollKey, r.Access, r.KeyMode = true, key, access, mode
		return r
	}
	insert := func(r polling.Reading) {
		t.Helper()
		if ok, err := s.InsertRepeaterReading(ctx, r, id, now); err != nil || !ok {
			t.Fatal(ok, err)
		}
	}
	want := func(step, key string, verified bool) {
		t.Helper()
		if k, v := storedPollKey(t, ctx, pool, obs); k != key || v != verified {
			t.Fatalf("%s: key %s verified %v", step, k[:8], v)
		}
	}
	ha, hb := hex.EncodeToString(a), hex.EncodeToString(b)

	// A reading names the key: kept, but only the observer's word for it.
	insert(signed(0xA, now.Add(-50*time.Minute), a, "guest", "own"))
	want("reading", ha, false)
	// The binding for the same key confirms it, even one dated before the reading.
	bind := func(key []byte, at time.Time) {
		t.Helper()
		if err := s.StorePollKeyBinding(ctx, polling.PollKeyBinding{Observer: obs, PollKey: key, Timestamp: at}, now); err != nil {
			t.Fatal(err)
		}
	}
	bind(a, now.Add(-24*time.Hour))
	want("binding", ha, true)
	// A late reading with another key, older than what is stored, changes nothing.
	insert(signed(0xB, now.Add(-55*time.Minute), b, "read_only", "own"))
	want("older reading", ha, true)
	// A newer one replaces the key, unverified again.
	insert(signed(0xC, now.Add(-40*time.Minute), b, "read_only", "own"))
	want("newer reading", hb, false)
	// The old binding replayed does not bring the old key back.
	bind(a, now.Add(-24*time.Hour))
	want("replayed binding", hb, false)
	// A newer binding wins over the readings.
	bind(a, now.Add(-time.Minute))
	want("new binding", ha, true)

	// A reading that leaves the access out keeps the last one known; an older one does not overwrite it.
	insert(signed(0xD, now.Add(-30*time.Minute), a, "read_write", "password"))
	st := pollReading(obs, 0xD, "status", now.Add(-20*time.Minute), nil)
	st.Signed, st.PollKey = true, a
	insert(st)
	var access, mode string
	if err := pool.QueryRow(ctx, `SELECT access, key_mode FROM polling_access WHERE observer_public_key = $1 AND target_public_key = $2`,
		obs, pollKey(0xD)).Scan(&access, &mode); err != nil || access != "read_write" || mode != "password" {
		t.Fatal(access, mode, err)
	}
	// An unsigned reading names no key and stores nothing.
	other := pollKey(2)
	otherID := pollObserver(t, ctx, s, other)
	if ok, err := s.InsertRepeaterReading(ctx, pollReading(other, 0xA, "status", now, nil), otherID, now); err != nil || !ok {
		t.Fatal(ok, err)
	}
	var n int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM observer_poll_keys WHERE observer_public_key = $1`, other).Scan(&n); err != nil || n != 0 {
		t.Fatal(n, err)
	}
}

func TestNodePollAccessReadPostgres(t *testing.T) {
	ctx, pool, s := pollStore(t)
	obs, standby, key, oldKey := pollKey(1), pollKey(2), pollKey(0x51), pollKey(0x52)
	id := pollObserver(t, ctx, s, obs)
	pollObserver(t, ctx, s, standby)
	target, second, obsNode := uuid.New(), uuid.New(), uuid.New()
	for nid, k := range map[uuid.UUID][]byte{target: pollKey(0xA), second: pollKey(0xB), obsNode: obs} {
		if _, err := pool.Exec(ctx, `INSERT INTO nodes (id, public_key, node_type, name) VALUES ($1, $2, 2, 'n')`, nid, k); err != nil {
			t.Fatal(err)
		}
	}
	now := time.Now().UTC().Truncate(time.Second)
	if _, err := pool.Exec(ctx, `INSERT INTO polling_claims (observer_public_key, observer_id, origin, client, policy_version, accepts_requests, request_slots, claimed_at, received_at)
		VALUES ($1, $2, 'o', 'fw', 'p', true, 7, $3, $3)`, obs, id, now); err != nil {
		t.Fatal(err)
	}
	for _, tk := range []byte{0xA, 0xB} {
		if _, err := pool.Exec(ctx, `INSERT INTO polling_candidates (observer_public_key, target_public_key, key_mode, requested, state, misses) VALUES ($1, $2, 'own', false, 'ok', 0)`,
			obs, pollKey(tk)); err != nil {
			t.Fatal(err)
		}
	}
	for i, o := range [][]byte{obs, standby} {
		if _, err := pool.Exec(ctx, `INSERT INTO polling_assignments (target_public_key, observer_public_key, rank, assigned_at) VALUES ($1, $2, $3, $4)`,
			pollKey(0xA), o, i, now); err != nil {
			t.Fatal(err)
		}
	}

	// Nothing known yet: the fields stay empty.
	np, err := s.GetNodePolling(ctx, target)
	if err != nil || np.Poller == nil || np.Poller.PollKey != "" || np.Poller.Access != "" {
		t.Fatalf("before: %+v %v", np.Poller, err)
	}

	read := func(tk byte, at time.Time, k []byte, access string) {
		t.Helper()
		r := pollReading(obs, tk, "telemetry", at, nil)
		r.Signed, r.PollKey, r.Access, r.KeyMode = true, k, access, "own"
		if ok, err := s.InsertRepeaterReading(ctx, r, id, now); err != nil || !ok {
			t.Fatal(ok, err)
		}
	}
	// 0xB was read with the earlier key, 0xA with the current one.
	read(0xB, now.Add(-50*time.Minute), oldKey, "read_only")
	read(0xA, now.Add(-40*time.Minute), key, "guest")

	np, err = s.GetNodePolling(ctx, target)
	if err != nil {
		t.Fatal(err)
	}
	if p := np.Poller; p.PollKey != hex.EncodeToString(key) || p.PollKeyVerified || p.Access != "guest" || p.KeyMode != "own" {
		t.Fatalf("poller: %+v", p)
	}
	if sb := np.Standbys[0]; sb.PollKey != "" || sb.Access != "" {
		t.Fatalf("standby carries a key: %+v", sb)
	}
	if err := s.StorePollKeyBinding(ctx, polling.PollKeyBinding{Observer: obs, PollKey: key, Timestamp: now}, now); err != nil {
		t.Fatal(err)
	}
	if np, err = s.GetNodePolling(ctx, target); err != nil || !np.Poller.PollKeyVerified {
		t.Fatalf("after binding: %+v %v", np.Poller, err)
	}

	pv, err := s.GetNodePoller(ctx, obsNode)
	if err != nil {
		t.Fatal(err)
	}
	if pv.PollKey != hex.EncodeToString(key) || !pv.PollKeyVerified || len(pv.Targets) != 2 {
		t.Fatalf("poller view: %+v", pv)
	}
	for _, tg := range pv.Targets {
		wantAccess := map[string]string{hex.EncodeToString(pollKey(0xA)): "guest", hex.EncodeToString(pollKey(0xB)): ""}[tg.PublicKey]
		if tg.Access != wantAccess {
			t.Errorf("target %s access %q, want %q", tg.PublicKey[:8], tg.Access, wantAccess)
		}
	}
	// A node that polls nothing has no key.
	if pv, err = s.GetNodePoller(ctx, target); err != nil || pv.PollKey != "" || pv.PollKeyVerified {
		t.Fatalf("non-poller: %+v %v", pv, err)
	}

	// Cleanup drops access older than the readings kept, and keys of observers that are gone.
	if _, err := pool.Exec(ctx, `INSERT INTO observer_poll_keys (observer_public_key, poll_key, as_of, received_at) VALUES ($1, $2, $3, $3)`,
		pollKey(9), key, now.Add(-48*time.Hour)); err != nil {
		t.Fatal(err)
	}
	if err := s.DeleteExpiredPolling(ctx, now.Add(-24*time.Hour), now.Add(-45*time.Minute)); err != nil {
		t.Fatal(err)
	}
	var access, keys int
	if err := pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM polling_access), (SELECT count(*) FROM observer_poll_keys)`).Scan(&access, &keys); err != nil || access != 1 || keys != 1 {
		t.Fatalf("after cleanup: access=%d keys=%d %v", access, keys, err)
	}
}
