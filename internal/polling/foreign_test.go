// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package polling

import (
	"context"
	"encoding/json"
	"testing"
	"time"
)

func fcand(key byte, snr float64) Candidate {
	c := cand(key, f64(snr), 3)
	c.Foreign = true
	return c
}

func TestPollHost(t *testing.T) {
	for in, want := range map[string]string{
		"https://Live.MeshCore.ca":         "live.meshcore.ca",
		"https://beacon.example.com:8443/": "beacon.example.com",
		"beacon.example.com":               "beacon.example.com",
		"http://beacon.example.com/api?x":  "beacon.example.com",
		"":                                 "",
		"https://":                         "",
		"https://bad host":                 "",
		"https://[::1]:8080":               "",
		"under_score.example":              "",
	} {
		if got := pollHost(in); got != want {
			t.Errorf("pollHost(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestParseClaimPollURL(t *testing.T) {
	raw := claimJSON(k32(1), t0, k32(9))
	c, err := ParseClaim(raw)
	if err != nil || c.PollHost != "" {
		t.Fatalf("no poll_url: host %q err %v", c.PollHost, err)
	}
	var m map[string]any
	_ = json.Unmarshal(raw, &m)
	m["poll_url"] = "https://live.example.com"
	raw, _ = json.Marshal(m)
	if c, err = ParseClaim(raw); err != nil || c.PollHost != "live.example.com" {
		t.Fatalf("poll_url: host %q err %v", c.PollHost, err)
	}
}

func TestElectForeignRanksBehind(t *testing.T) {
	// The foreign observer hears the repeater best and still ranks last.
	wantOrder(t, Elect([]Candidate{fcand('F', 12), cand('A', f64(2), 1), cand('B', nil, 0)}, nil), "ABF")
	wantOrder(t, Elect([]Candidate{fcand('F', 3), fcand('G', 9)}, nil), "GF")
}

func TestElectForeignPollerGivesWay(t *testing.T) {
	wantOrder(t, Elect([]Candidate{fcand('F', 12), cand('A', nil, 0)}, []byte{'F'}), "AF")
	// And it never takes the slot from an observer that follows this server.
	wantOrder(t, Elect([]Candidate{fcand('F', 12), cand('A', f64(1), 1)}, []byte{'A'}), "AF")
}

func TestElectRequestedSkipsForeign(t *testing.T) {
	f := rcand('F', 9)
	f.Foreign = true
	out, wait := ElectRequested([]Candidate{f}, nil, false)
	if len(out) != 0 || wait != ReasonNoObserver {
		t.Fatalf("foreign took a request: %+v %q", out, wait)
	}
}

func TestDecideForeignLocalDoesNotHoldARequestedTarget(t *testing.T) {
	in := ElectionInput{Cands: []Candidate{fcand('F', 9)}, Requested: true, RequestCands: []Candidate{rcand('Q', 2)}}
	el := Decide(in, allObservers)
	wantOrder(t, el.Assignments, "QF")
	if !el.Assignments[0].Requested || el.Assignments[1].Requested || el.WaitReason != "" {
		t.Fatalf("request observer first, foreign behind as local: %+v %q", el.Assignments, el.WaitReason)
	}
	// With nobody to take the request the foreign poller's readings still count.
	in.RequestCands = nil
	el = Decide(in, allObservers)
	wantOrder(t, el.Assignments, "F")
	if el.Assignments[0].Requested || el.WaitReason != "" {
		t.Fatalf("foreign alone: %+v %q", el.Assignments, el.WaitReason)
	}
}

func TestDecideNeverAssignsAnObserverTwice(t *testing.T) {
	// The two candidate reads can disagree when an ask clears the mark between them.
	q := rcand('Q', 5)
	in := ElectionInput{Cands: []Candidate{fcand('Q', 5), fcand('F', 9)}, Requested: true, RequestCands: []Candidate{q}}
	el := Decide(in, allObservers)
	wantOrder(t, el.Assignments, "QF")
	if !el.Assignments[0].Requested {
		t.Fatalf("%+v", el.Assignments)
	}
}

func TestNoteAskFailureIsRetried(t *testing.T) {
	s, st, _ := newSvc(t, true)
	s.SetAsks(st)
	st.known = map[string]bool{}
	obs := k32(1)
	s.noteAsk(context.Background(), obs) // not an observer yet: nothing cached
	st.known[hx(obs)] = true
	s.noteAsk(context.Background(), obs)
	if st.askWrites != 1 {
		t.Fatalf("writes = %d, want 1", st.askWrites)
	}
}

func storedForeign(st *fakeStore, obs []byte) bool {
	st.mu.Lock()
	defer st.mu.Unlock()
	return st.claims[hx(obs)].foreign
}

func TestHandleClaimForeignUnlessAskedOrNamed(t *testing.T) {
	s, st, ck := newSvc(t, true)
	s.cfg.PublicHosts = []string{"beacon.example.com"}
	s.SetAsks(st)
	obs, ctx := k32(1), context.Background()

	s.HandleClaim(ctx, hx(obs), claimJSON(obs, ck.now(), k32(9)))
	if !storedForeign(st, obs) {
		t.Fatal("a claim from an observer that never asked is foreign")
	}

	if _, err := s.Policy(ctx, Caller{Observer: obs}); err != nil {
		t.Fatal(err)
	}
	ck.t = ck.t.Add(time.Minute)
	s.HandleClaim(ctx, hx(obs), claimJSON(obs, ck.now(), k32(9)))
	if storedForeign(st, obs) {
		t.Fatal("an observer that asked follows this server")
	}

	ck.t = ck.t.Add(AskWindow + time.Minute)
	s.HandleClaim(ctx, hx(obs), claimJSON(obs, ck.now(), k32(9)))
	if !storedForeign(st, obs) {
		t.Fatal("an old ask no longer counts")
	}

	var m map[string]any
	ck.t = ck.t.Add(time.Minute)
	_ = json.Unmarshal(claimJSON(obs, ck.now(), k32(9)), &m)
	m["poll_url"] = "https://beacon.example.com"
	raw, _ := json.Marshal(m)
	s.HandleClaim(ctx, hx(obs), raw)
	if storedForeign(st, obs) {
		t.Fatal("a claim naming this server follows it")
	}

	ck.t = ck.t.Add(time.Minute)
	_ = json.Unmarshal(claimJSON(obs, ck.now(), k32(9)), &m)
	m["poll_url"] = "https://other.example.com"
	raw, _ = json.Marshal(m)
	s.HandleClaim(ctx, hx(obs), raw)
	if !storedForeign(st, obs) {
		t.Fatal("a claim naming another server, from an observer that has not asked, is foreign")
	}
}

func TestPolicyRecordsAskOncePerInterval(t *testing.T) {
	s, st, ck := newSvc(t, true)
	s.SetAsks(st)
	obs, ctx := k32(1), context.Background()
	for range 3 {
		if _, err := s.Policy(ctx, Caller{Observer: obs}); err != nil {
			t.Fatal(err)
		}
	}
	if st.askWrites != 1 {
		t.Fatalf("writes = %d, want 1", st.askWrites)
	}
	ck.t = ck.t.Add(askWriteEvery)
	_, _ = s.Policy(ctx, Caller{Observer: obs})
	if st.askWrites != 2 {
		t.Fatalf("writes after the interval = %d, want 2", st.askWrites)
	}
	// No key, a blocked observer and a key that is not an observer record nothing.
	_, _ = s.Policy(ctx, Caller{})
	st.blocked[hx(k32(2))] = true
	_, _ = s.Policy(ctx, Caller{Observer: k32(2)})
	st.known = map[string]bool{}
	_, _ = s.Policy(ctx, Caller{Observer: k32(3)})
	_, _ = s.Policy(ctx, Caller{Observer: k32(3)})
	if st.askWrites != 2 || len(s.asked) != 1 {
		t.Fatalf("writes = %d, cached = %d", st.askWrites, len(s.asked))
	}
}
