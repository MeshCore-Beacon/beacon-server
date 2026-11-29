// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package db

import (
	"bytes"
	"encoding/hex"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/MeshCore-Beacon/beacon-server/internal/config"
	"github.com/MeshCore-Beacon/beacon-server/internal/polling"
	"github.com/google/uuid"
)

const (
	foreignOwnBroker   = "mqtt.own.example"
	foreignOtherBroker = "mqtt.other.example"
)

// newForeignWorld is a request world whose server checks foreign claims.
func newForeignWorld(t *testing.T) *reqWorld {
	t.Helper()
	w := newReqWorld(t, "")
	cfg := config.ResolvedPolling{Enabled: true, RequestObservers: config.RequestObserversAll,
		ForeignCheck: true, PublicHost: "beacon.example.com", MQTTHosts: []string{foreignOwnBroker}}
	w.svc = polling.NewService(w.s, cfg, func() time.Time { return w.now }, slog.New(slog.DiscardHandler))
	w.svc.SetRequests(w.s, w.sealer)
	w.reqs = polling.NewRequestService(w.s, w.sealer, w.svc, 3, func() time.Time { return w.now }, slog.New(slog.DiscardHandler))
	return w
}

// claimVia sends an unsigned claim as if a rebroadcaster had tagged it with the broker it arrived on.
func (w *reqWorld) claimVia(d reqDevice, host string, slots int, nodes ...string) {
	w.t.Helper()
	w.svc.HandleClaim(w.ctx, hex.EncodeToString(d.pub), host, reqClaimJSON(d.pub, w.now, slots, nodes...))
}

func (w *reqWorld) reading(d reqDevice, target byte, tag int) {
	w.t.Helper()
	w.svc.HandleReading(w.ctx, hex.EncodeToString(d.pub), pollReadingJSON(d.pub, pollKey(target), w.now, tag))
}

func (w *reqWorld) assigned(target byte) []string {
	w.t.Helper()
	rows, err := w.pool.Query(w.ctx, `SELECT encode(observer_public_key,'hex') FROM polling_assignments WHERE target_public_key = $1 ORDER BY rank`, pollKey(target))
	if err != nil {
		w.t.Fatal(err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var k string
		if err := rows.Scan(&k); err != nil {
			w.t.Fatal(err)
		}
		out = append(out, k[:8])
	}
	return out
}

type storedReading struct{ foreign, trusted bool }

func (w *reqWorld) stored(d reqDevice, target byte) []storedReading {
	w.t.Helper()
	rows, err := w.pool.Query(w.ctx, `SELECT foreign_source, trusted FROM repeater_readings WHERE observer_public_key = $1 AND target_public_key = $2 ORDER BY id`, d.pub, pollKey(target))
	if err != nil {
		w.t.Fatal(err)
	}
	defer rows.Close()
	var out []storedReading
	for rows.Next() {
		var r storedReading
		if err := rows.Scan(&r.foreign, &r.trusted); err != nil {
			w.t.Fatal(err)
		}
		out = append(out, r)
	}
	return out
}

func TestPollingForeignClaimsPostgres(t *testing.T) {
	w := newForeignWorld(t)
	ctx, s, pool := w.ctx, w.s, w.pool
	own, foreign, stranger := newReqDevice(1), newReqDevice(2), newReqDevice(3)
	const tg = byte(0xA1)
	nodeID := w.node(tg)
	// The foreign observer hears the repeater best, this server's own less well, the stranger not at all.
	pollHearAdvert(t, ctx, pool, pollKey(tg), pollObserver(t, ctx, s, own.pub), w.now.Add(-time.Hour), 3)
	pollHearAdvert(t, ctx, pool, pollKey(tg), pollObserver(t, ctx, s, foreign.pub), w.now.Add(-time.Hour), 12)
	pollObserver(t, ctx, s, stranger.pub)

	w.claimVia(own, foreignOwnBroker, 2, reqNode(pollKey(tg), false, "ok"))
	w.claimVia(foreign, foreignOtherBroker, 2, reqNode(pollKey(tg), false, "ok"))

	// Only this server's own observer is in the line-up, whatever the foreign one's signal.
	short := func(d reqDevice) string { return hex.EncodeToString(d.pub)[:8] }
	if got := w.assigned(tg); len(got) != 1 || got[0] != short(own) {
		t.Fatalf("assignments: %v", got)
	}
	if _, ok := w.owners(foreign, tg); ok {
		t.Fatal("a foreign observer got an owners entry")
	}
	if e, ok := w.owners(own, tg); !ok || e.Role != "polling" {
		t.Fatalf("own observer: %+v %v", e, ok)
	}
	// It polls, so it is tagged a poller; it only takes no orders here.
	if !s.IsPollerByPubkey(ctx, foreign.pub) || !s.IsPollerByPubkey(ctx, own.pub) {
		t.Fatal("an observer with a claim, own or foreign, is a poller")
	}

	// Readings: the own one is trusted through its place in the line-up; the foreign one on its own advert
	// evidence; a stranger's, with no claim and no evidence, is kept but not trusted.
	w.reading(own, tg, 1)
	e, _ := w.owners(own, tg)
	ownLatest := e.LatestTS
	w.now = w.now.Add(10 * time.Minute)
	w.reading(foreign, tg, 2)
	w.reading(stranger, tg, 3)
	for name, tc := range map[string]struct {
		d    reqDevice
		want storedReading
	}{"own": {own, storedReading{false, true}}, "foreign": {foreign, storedReading{true, true}}, "stranger": {stranger, storedReading{true, false}}} {
		if got := w.stored(tc.d, tg); len(got) != 1 || got[0] != tc.want {
			t.Errorf("%s reading: %+v, want %+v", name, got, tc.want)
		}
	}
	// A foreign reading never tells this server's poller the repeater is fresh.
	if e, _ := w.owners(own, tg); ownLatest == nil || e.LatestTS == nil || *e.LatestTS != *ownLatest {
		t.Fatalf("latest_ts moved to a foreign reading: %v, was %v", e.LatestTS, ownLatest)
	}
	// The same spacing holds for a foreign observer as for any other.
	w.reading(foreign, tg, 4)
	if got := w.stored(foreign, tg); len(got) != 1 {
		t.Fatalf("a second foreign reading inside the spacing was stored: %+v", got)
	}

	// The telemetry read says which readings are foreign; the polling view lists who they came from.
	readings, _, _, err := s.GetNodeReadings(ctx, nodeID, w.now.Add(-time.Hour), time.Time{}, false)
	if err != nil || len(readings) != 2 || readings[0].Foreign || !readings[1].Foreign {
		t.Fatalf("readings: %+v %v", readings, err)
	}
	view, err := s.GetNodePolling(ctx, nodeID)
	if err != nil || view.Poller == nil || len(view.Standbys) != 0 || len(view.Foreign) != 2 {
		t.Fatalf("polling view: %+v %v", view, err)
	}
	for _, f := range view.Foreign {
		claimed := f.ObserverID == pollObserver(t, ctx, s, foreign.pub)
		if f.Claimed != claimed || f.LatestReadingAt == nil || f.PollHost != nil || f.Signed {
			t.Errorf("foreign reporter: %+v", f)
		}
	}

	// The own observer starts following another server: it leaves the line-up at once.
	w.now = w.now.Add(time.Minute)
	w.claimVia(own, foreignOtherBroker, 2, reqNode(pollKey(tg), false, "ok"))
	if got := w.assigned(tg); len(got) != 0 {
		t.Fatalf("a foreign observer kept its place: %v", got)
	}
	if _, ok := w.owners(own, tg); ok {
		t.Fatal("an observer that turned foreign still has an owners entry")
	}
	// And comes back.
	w.now = w.now.Add(time.Minute)
	w.claimVia(own, foreignOwnBroker, 2, reqNode(pollKey(tg), false, "ok"))
	if got := w.assigned(tg); len(got) != 1 || got[0] != short(own) {
		t.Fatalf("back in the line-up: %v", got)
	}
	var both int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM polling_foreign_claims WHERE observer_public_key = $1`, own.pub).Scan(&both); err != nil || both != 0 {
		t.Fatalf("own observer still has a foreign claim: %d %v", both, err)
	}

	// Old foreign claims go with the old claims.
	if err := s.DeleteExpiredPolling(ctx, w.now.Add(time.Hour), w.now.Add(-24*time.Hour)); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM polling_foreign_claims`).Scan(&both); err != nil || both != 0 {
		t.Fatalf("foreign claims after cleanup: %d %v", both, err)
	}
}

// The same unsigned claim arriving by two brokers is this server's own if either route was, in either order.
func TestPollingForeignClaimTwoRoutesPostgres(t *testing.T) {
	for _, ownFirst := range []bool{true, false} {
		w := newForeignWorld(t)
		d := newReqDevice(1)
		pollObserver(t, w.ctx, w.s, d.pub)
		raw := reqClaimJSON(d.pub, w.now, 2, reqNode(pollKey(0xA1), false, "ok"))
		hosts := []string{foreignOwnBroker, foreignOtherBroker}
		if !ownFirst {
			hosts[0], hosts[1] = hosts[1], hosts[0]
		}
		w.svc.HandleClaim(w.ctx, hex.EncodeToString(d.pub), hosts[0], raw)
		w.now = w.now.Add(polling.ClaimMinInterval + time.Second)
		w.svc.HandleClaim(w.ctx, hex.EncodeToString(d.pub), hosts[1], raw)
		var own, foreign int
		if err := w.pool.QueryRow(w.ctx, `SELECT (SELECT count(*) FROM polling_claims), (SELECT count(*) FROM polling_foreign_claims)`).Scan(&own, &foreign); err != nil {
			t.Fatal(err)
		}
		if own != 1 || foreign != 0 {
			t.Errorf("own route first=%v: own %d foreign %d", ownFirst, own, foreign)
		}
	}
}

func TestPollingForeignRequestNeedsAcknowledgementPostgres(t *testing.T) {
	w := newForeignWorld(t)
	ctx, s, pool := w.ctx, w.s, w.pool
	alice := newUser(t, ctx, s, "alice")
	own, foreign := newReqDevice(1), newReqDevice(2)
	const tg = byte(0xA1)
	node := w.node(tg)
	pollHearAdvert(t, ctx, pool, pollKey(tg), pollObserver(t, ctx, s, own.pub), w.now.Add(-time.Hour), 3)
	pollHearAdvert(t, ctx, pool, pollKey(tg), pollObserver(t, ctx, s, foreign.pub), w.now.Add(-time.Hour), 12)
	// The own observer takes requests but does not poll this repeater itself; the foreign one polls it.
	w.claimVia(own, foreignOwnBroker, 2)
	w.claimVia(foreign, foreignOtherBroker, 2, reqNode(pollKey(tg), false, "ok"))

	if _, err := w.reqs.Create(ctx, alice.ID, node, nil); !errors.Is(err, polling.ErrForeignPoller) {
		t.Fatalf("without the acknowledgement: %v", err)
	}
	r, err := w.reqs.CreateAck(ctx, alice.ID, node, nil, true)
	if err != nil {
		t.Fatal(err)
	}
	// The request goes to this server's own observer, never the foreign one, however well it hears the repeater.
	got := w.status(alice.ID, r.ID)
	if got.Status != polling.StatusActive || got.PollerID == nil || *got.PollerID != pollObserver(t, ctx, s, own.pub) {
		t.Fatalf("request: %+v", got)
	}
	if e, ok := w.owners(own, tg); !ok || !e.Requested {
		t.Fatalf("own observer was not handed the request: %+v %v", e, ok)
	}

	// A repeater only a claimless observer reports on needs it too, for a day after its last reading.
	const tg2 = byte(0xA2)
	node2 := w.node(tg2)
	w.reading(foreign, tg2, 9)
	if _, err := w.reqs.Create(ctx, alice.ID, node2, nil); !errors.Is(err, polling.ErrForeignPoller) {
		t.Fatalf("reading-only reporter: %v", err)
	}
	// One nobody outside reports on does not.
	if _, err := w.reqs.Create(ctx, alice.ID, w.node(0xA3), nil); err != nil {
		t.Fatalf("no foreign reporter: %v", err)
	}
}

func TestNodePollerForeignPostgres(t *testing.T) {
	w := newForeignWorld(t)
	ctx, s, pool := w.ctx, w.s, w.pool
	foreign, local := newReqDevice(2), newReqDevice(3)
	const tg = byte(0xA1)
	target := w.node(tg)
	pollObserver(t, ctx, s, foreign.pub)
	pollObserver(t, ctx, s, local.pub)
	nodeOf := func(d reqDevice) uuid.UUID {
		t.Helper()
		var id uuid.UUID
		if err := pool.QueryRow(ctx, `INSERT INTO nodes (public_key, node_type, name) VALUES ($1, 2, 'Obs') RETURNING id`, d.pub).Scan(&id); err != nil {
			t.Fatal(err)
		}
		return id
	}
	w.claimVia(foreign, foreignOtherBroker, 2, reqNode(pollKey(tg), false, "no_reply"))
	w.reading(foreign, tg, 1)
	w.reading(local, tg, 2)

	foreignNode, localNode := nodeOf(foreign), nodeOf(local)
	if observer, poller := s.AdvertRoles(ctx, foreign.pub); !observer || !poller {
		t.Errorf("advert for a registered foreign claimant: observer=%t poller=%t", observer, poller)
	}
	if observer, poller := s.AdvertRoles(ctx, local.pub); !observer || poller {
		t.Errorf("advert for a readings-only observer: observer=%t poller=%t", observer, poller)
	}
	// The node flags: a foreign claim makes a poller, marked foreign; readings alone do not.
	if n, err := s.GetNode(ctx, foreignNode); err != nil || !n.IsPoller || !n.IsForeignPoller {
		t.Fatalf("foreign node flags: %+v %v", n, err)
	}
	if n, err := s.GetNode(ctx, localNode); err != nil || n.IsPoller || n.IsForeignPoller {
		t.Fatalf("readings-only node flags: %+v %v", n, err)
	}
	// A foreign observer with a claim: the claim is marked, its targets are all unassigned.
	p, err := s.GetNodePoller(ctx, foreignNode)
	if err != nil || p.Claim == nil || !p.Claim.Foreign || !p.Claim.Live || p.Claim.Signed || p.Claim.PollHost != nil ||
		p.Readings24h != 1 || p.ForeignReadings24h != 1 || len(p.Targets) != 1 {
		t.Fatalf("foreign poller: %+v %+v %v", p, p.Claim, err)
	}
	if tgt := p.Targets[0]; tgt.Role != "unassigned" || tgt.State != "no_reply" || tgt.NodeID == nil || *tgt.NodeID != target ||
		!bytes.Equal(pollKey(tg), mustHex(t, tgt.PublicKey)) || tgt.LatestReadingAt == nil {
		t.Fatalf("target: %+v", p.Targets[0])
	}
	// One that only sends readings, as an observer in local mode does: no claim, but its readings are counted.
	p, err = s.GetNodePoller(ctx, localNode)
	if err != nil || p.Claim != nil || p.Readings24h != 1 || p.ForeignReadings24h != 1 || len(p.Targets) != 0 {
		t.Fatalf("reading-only: %+v %v", p, err)
	}
}

func mustHex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// claimed says whether the foreign observer's claim names this target, not merely that it has a claim.
func TestPollingForeignClaimedIsPerTargetPostgres(t *testing.T) {
	w := newForeignWorld(t)
	ctx, s := w.ctx, w.s
	d := newReqDevice(2)
	pollObserver(t, ctx, s, d.pub)
	a, b := w.node(0xA1), w.node(0xA2)
	w.reading(d, 0xA1, 1)
	w.now = w.now.Add(time.Minute)
	w.claimVia(d, foreignOtherBroker, 2, reqNode(pollKey(0xA2), false, "ok"))
	for node, want := range map[uuid.UUID]bool{a: false, b: true} {
		v, err := s.GetNodePolling(ctx, node)
		if err != nil || len(v.Foreign) != 1 || v.Foreign[0].Claimed != want {
			t.Fatalf("claimed want %v: %+v %v", want, v.Foreign, err)
		}
	}
}

// With polling.authority approved a claimless reading is trusted only from an approved observer.
func TestPollingForeignReadingNeedsApprovalPostgres(t *testing.T) {
	w := newForeignWorld(t)
	ctx, s, pool := w.ctx, w.s, w.pool
	cfg := config.ResolvedPolling{Enabled: true, RequestObservers: config.RequestObserversAll, Authority: config.PollingAuthorityApproved,
		ForeignCheck: true, PublicHost: "beacon.example.com", MQTTHosts: []string{foreignOwnBroker}}
	w.svc = polling.NewService(s, cfg, func() time.Time { return w.now }, slog.New(slog.DiscardHandler))
	plain, approved := newReqDevice(2), newReqDevice(3)
	const tg = byte(0xA1)
	for _, d := range []reqDevice{plain, approved} {
		pollHearAdvert(t, ctx, pool, pollKey(tg), pollObserver(t, ctx, s, d.pub), w.now.Add(-time.Hour), 8)
	}
	if err := s.SetPollingObserver(ctx, approved.pub, false, true, ""); err != nil {
		t.Fatal(err)
	}
	w.reading(plain, tg, 1)
	w.reading(approved, tg, 2)
	if got := w.stored(plain, tg); len(got) != 1 || got[0] != (storedReading{true, false}) {
		t.Fatalf("unapproved: %+v", got)
	}
	if got := w.stored(approved, tg); len(got) != 1 || got[0] != (storedReading{true, true}) {
		t.Fatalf("approved: %+v", got)
	}
}

// A requested repeater is assigned before the device's claim names it. A reading it sends in between is its own,
// and when it then turns foreign it loses that assignment at once, named in its claim or not.
func TestPollingForeignRequestedAssignmentPostgres(t *testing.T) {
	w := newForeignWorld(t)
	ctx, s, pool := w.ctx, w.s, w.pool
	alice := newUser(t, ctx, s, "alice")
	d, other := newReqDevice(1), newReqDevice(2)
	const tg = byte(0xA1)
	node := w.node(tg)
	pollHearAdvert(t, ctx, pool, pollKey(tg), pollObserver(t, ctx, s, d.pub), w.now.Add(-time.Hour), 9)
	pollHearAdvert(t, ctx, pool, pollKey(tg), pollObserver(t, ctx, s, other.pub), w.now.Add(-time.Hour), 2)
	w.claimVia(d, foreignOwnBroker, 2)
	r, err := w.reqs.Create(ctx, alice.ID, node, nil)
	if err != nil {
		t.Fatal(err)
	}
	short := func(x reqDevice) string { return hex.EncodeToString(x.pub)[:8] }
	if got := w.assigned(tg); len(got) != 1 || got[0] != short(d) {
		t.Fatalf("assigned: %v", got)
	}
	w.reading(d, tg, 1)
	if got := w.stored(d, tg); len(got) != 1 || got[0] != (storedReading{false, true}) {
		t.Fatalf("an assigned observer's reading before its claim names the target: %+v", got)
	}
	if e, ok := w.owners(d, tg); !ok || e.LatestTS == nil {
		t.Fatalf("its own reading does not count as the newest: %+v %v", e, ok)
	}

	// It turns foreign with a claim that does not name the requested target. Nobody else takes requests yet.
	w.now = w.now.Add(time.Minute)
	w.claimVia(d, foreignOtherBroker, 2)
	if got := w.assigned(tg); len(got) != 0 {
		t.Fatalf("a foreign observer kept a requested assignment: %v", got)
	}
	waiting := w.status(alice.ID, r.ID)
	if waiting.Status != polling.StatusWaiting || waiting.PollerID != nil {
		t.Fatalf("request after its only observer turned foreign: %+v", waiting)
	}
	// A status that changes because the poll changed carries the time it did.
	if !waiting.UpdatedAt.After(r.UpdatedAt) {
		t.Fatalf("updated %v, was %v when created", waiting.UpdatedAt, r.UpdatedAt)
	}
	// Another observer that takes requests gets it.
	w.claimVia(other, foreignOwnBroker, 2)
	if err := w.svc.ElectAll(ctx); err != nil {
		t.Fatal(err)
	}
	if got := w.assigned(tg); len(got) != 1 || got[0] != short(other) {
		t.Fatalf("reassigned: %v", got)
	}
	if got := w.status(alice.ID, r.ID); got.Status != polling.StatusActive || !got.UpdatedAt.After(waiting.UpdatedAt) {
		t.Fatalf("request after reassignment: %+v", got)
	}
}

// A foreign observer's earlier readings do not become the newest reading when it joins this server.
func TestPollingForeignReadingNeverLatestPostgres(t *testing.T) {
	w := newForeignWorld(t)
	ctx, s, pool := w.ctx, w.s, w.pool
	d := newReqDevice(1)
	const tg = byte(0xA1)
	w.node(tg)
	pollHearAdvert(t, ctx, pool, pollKey(tg), pollObserver(t, ctx, s, d.pub), w.now.Add(-time.Hour), 9)
	w.claimVia(d, foreignOtherBroker, 2, reqNode(pollKey(tg), false, "ok"))
	w.reading(d, tg, 1)
	w.now = w.now.Add(time.Minute)
	w.claimVia(d, foreignOwnBroker, 2, reqNode(pollKey(tg), false, "ok"))
	e, ok := w.owners(d, tg)
	if !ok || e.Role != "polling" || e.LatestTS != nil {
		t.Fatalf("after joining: %+v %v", e, ok)
	}
}

// A server that starts checking drops the claims that were not placed under its settings, and only those.
func TestPollingDropUnplacedClaimsPostgres(t *testing.T) {
	w := newForeignWorld(t)
	ctx, s, pool := w.ctx, w.s, w.pool
	before, placed := newReqDevice(1), newReqDevice(2)
	const tg = byte(0xA1)
	w.node(tg)
	// One claim stored with the check off, one taken as this server's own with it on.
	off := polling.NewService(s, config.ResolvedPolling{Enabled: true}, func() time.Time { return w.now }, slog.New(slog.DiscardHandler))
	pollObserver(t, ctx, s, before.pub)
	off.HandleClaim(ctx, hex.EncodeToString(before.pub), "", reqClaimJSON(before.pub, w.now, 2, reqNode(pollKey(tg), false, "ok")))
	pollObserver(t, ctx, s, placed.pub)
	w.claimVia(placed, foreignOwnBroker, 2, reqNode(pollKey(tg), false, "ok"))
	policy := config.ResolvedPolling{ForeignCheck: true, PublicHost: "beacon.example.com", MQTTHosts: []string{foreignOwnBroker}}.ClaimPolicy()

	n, err := s.DropUnplacedPollingClaims(ctx, policy)
	if err != nil || n != 1 {
		t.Fatalf("dropped %d %v", n, err)
	}
	var left []byte
	if err := pool.QueryRow(ctx, `SELECT observer_public_key FROM polling_claims`).Scan(&left); err != nil || !bytes.Equal(left, placed.pub) {
		t.Fatalf("left: %x %v", left, err)
	}
	if _, ok := w.owners(before, tg); ok {
		t.Fatal("a dropped claim still gets an owners entry")
	}
	// The election pass clears what the dropped claim held.
	if err := w.svc.ElectAll(ctx); err != nil {
		t.Fatal(err)
	}
	if got := w.assigned(tg); len(got) != 1 || got[0] != hex.EncodeToString(placed.pub)[:8] {
		t.Fatalf("assignments: %v", got)
	}
	// Other settings place nothing: everything goes.
	if n, err := s.DropUnplacedPollingClaims(ctx, "other"); err != nil || n != 1 {
		t.Fatalf("under other settings: %d %v", n, err)
	}
}
