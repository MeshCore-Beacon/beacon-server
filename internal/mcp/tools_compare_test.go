// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"fmt"
	"net/http"
	"strings"
	"testing"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestCompareNodes(t *testing.T) {
	f := newFakeReads()
	for _, id := range []string{nodeA, nodeB} {
		f.json("/nodes/"+id, `{"id":"`+id+`","name":"n","neighbors":[{"id":"x"}]}`)
		f.json("/nodes/"+id+"/activity", activityJSON)
	}
	srv := newTestServer(t, testConfig(t, nil), f)
	env, res := call(t, connect(t, srv.URL, ""), "beacon_compare", map[string]any{"kind": "nodes", "a": nodeA, "b": nodeB, "range": "168h"})
	if res.IsError {
		t.Fatalf("%+v", env.Error)
	}
	if env.Quality["comparable"] != true || env.Quality["reason"] != nil {
		t.Errorf("the same window: %v", env.Quality)
	}
	a := env.Data.(map[string]any)["a"].(map[string]any)
	heard := a["activity"].(map[string]any)
	sum := heard["summary"].(map[string]any)
	if a["node"].(map[string]any)["neighbors"] != nil || sum["points"] != nil || sum["distinctPacketHashes"] != 1.0 || heard["since"] != "2026-01-01T11:37:01Z" {
		t.Errorf("comparison is not node details and activity totals: %v", a)
	}
	if f.count() != 4 {
		t.Errorf("want 4 reads, got %d", f.count())
	}
}

func TestCompareObservers(t *testing.T) {
	f := newFakeReads()
	f.json("/stats/observer-comparison", `{"both":3}`)
	srv := newTestServer(t, testConfig(t, nil), f)
	env, _ := call(t, connect(t, srv.URL, ""), "beacon_compare", map[string]any{"kind": "observers", "a": nodeA, "b": nodeB, "iata": "GOT", "since": "6h"})
	q := f.last(t).URL.Query()
	if env.Status != "ok" || env.Scope["a"] != nodeA || env.Scope["kind"] != "observers" || q.Get("observerA") != nodeA || q.Get("observerB") != nodeB || q.Get("iatas") != "GOT" || !q.Has("since") || !q.Has("until") {
		t.Errorf("%+v %v", env, q)
	}
	if limits, _ := env.Scope["areaLimits"].(string); !strings.Contains(limits, "packets") {
		t.Errorf("what the area did: %v", env.Scope)
	}
}

func TestCompareAreasOverTheSameHours(t *testing.T) {
	f := newFakeReads()
	since := int64(1767225600000)
	f.json("/stats/node-types", `[]`)
	calls := map[string]int{}
	f.routes["/stats/overview"] = func(r *http.Request) (int, string) {
		area := r.URL.Query().Get("iatas") + r.URL.Query().Get("region")
		calls[area]++
		if area == "YOW" && calls[area] == 1 {
			return 200, overviewJSON(since, 1, 1)
		}
		return 200, overviewJSON(since+hourMs, 1, 2, since+2*hourMs)
	}
	srv := newTestServer(t, testConfig(t, nil), f)
	cs := connect(t, srv.URL, "")
	env, res := call(t, cs, "beacon_compare", map[string]any{"kind": "areas", "a": "yow", "b": "east-coast"})
	if res.IsError || env.Scope["a"] != "YOW" || env.Scope["b"] != "east-coast" || env.Scope["since"] != "2026-01-01T01:00:00Z" {
		t.Fatalf("scope %v error %+v", env.Scope, env.Error)
	}
	if calls["YOW"] != 2 || calls["east-coast"] != 1 {
		t.Errorf("overview reads %v", calls)
	}
	for _, side := range []string{"a", "b"} {
		if q, _ := env.Quality[side].(map[string]any); q["completeHours"] != 23.0 {
			t.Errorf("%s quality %v", side, q)
		}
	}
	if env, res := call(t, cs, "beacon_compare", map[string]any{"kind": "areas", "a": "YOW", "b": "nowhere"}); env.Status != "not_found" || env.UnknownAreas[0] != "nowhere" || res.IsError {
		t.Errorf("an unknown area: %+v", env)
	}
	if _, res := call(t, cs, "beacon_compare", map[string]any{"kind": "areas", "a": "YOW", "b": "a&iatas=YUL"}); !res.IsError {
		t.Errorf("an area with query characters was accepted")
	}
}

// Two trailing windows of the same length need not be the same window, nor know the same hours.
func TestCompareNodesSaysWhenCoverageDiffers(t *testing.T) {
	const since = int64(1767225600000)
	f := newFakeReads()
	f.json("/nodes/"+nodeA, `{"id":"`+nodeA+`"}`)
	f.json("/nodes/"+nodeB, `{"id":"`+nodeB+`"}`)
	srv := newTestServer(t, testConfig(t, nil), f)
	cs := connect(t, srv.URL, "")
	window := func(shift, rolled, raw int64) string {
		return fmt.Sprintf(`{"windowStart":%d,"windowEnd":%d,"rolledUntil":%d,"rawFrom":%d,"range":"24h","summary":{"observations":0},"points":[]}`,
			since+shift, since+shift+24*hourMs, since+rolled*hourMs, since+raw*hourMs)
	}
	for _, c := range []struct {
		name, a, b string
		comparable bool
		reason     any
	}{
		{"the same", window(0, 20, 22), window(0, 20, 22), true, nil},
		{"different ends", window(0, 20, 20), window(90_500, 20, 20), false, "different_bounds"},
		{"different gaps", window(0, 20, 22), window(0, 20, 21), false, "different_missing_hours"},
		{"gaps outside the window", window(0, -9, -5), window(0, -9, -3), true, nil},
	} {
		f.json("/nodes/"+nodeA+"/activity", c.a)
		f.json("/nodes/"+nodeB+"/activity", c.b)
		before := f.count()
		env, _ := call(t, cs, "beacon_compare", map[string]any{"kind": "nodes", "a": nodeA, "b": nodeB})
		if env.Status != "ok" || env.Quality["comparable"] != c.comparable || env.Quality["reason"] != c.reason || strings.Contains(env.Summary, "same window") != c.comparable {
			t.Errorf("%s: quality %v, %s", c.name, env.Quality, env.Summary)
		}
		if f.count()-before != 4 {
			t.Errorf("%s: %d reads", c.name, f.count()-before)
		}
		side := env.Data.(map[string]any)["b"].(map[string]any)["activity"].(map[string]any)
		if c.reason == "different_bounds" && (env.Quality["boundsDifferBySeconds"] != 90.5 || side["since"] != "2026-01-01T00:01:30.5Z") {
			t.Errorf("%s: %v %v", c.name, env.Quality, side)
		}
		if c.reason == "different_missing_hours" && side["unknownUntil"] != "2026-01-01T21:00:00Z" {
			t.Errorf("%s: %v", c.name, side)
		}
	}
}

func TestCompareAreasSaysWhenCoverageDiffers(t *testing.T) {
	const since = int64(1767225600000)
	f := newFakeReads()
	f.json("/stats/node-types", `[]`)
	srv := newTestServer(t, testConfig(t, nil), f)
	cs := connect(t, srv.URL, "")
	for _, c := range []struct {
		name, yow, got string
		comparable     bool
		reason         any
		reads          int // of the overview
	}{
		{"the same hours missing", overviewJSON(since, 1, 1, since+hourMs), overviewJSON(since, 1, 1, since+hourMs), true, nil, 2},
		{"23 of 24 each, not the same 23", overviewJSON(since, 1, 1, since+hourMs), overviewJSON(since, 1, 1, since+2*hourMs), false, "different_missing_hours", 2},
		{"the same end, another start", overviewJSON(since, 1, 1), strings.Replace(overviewJSON(since, 1, 1), fmt.Sprint(since), fmt.Sprint(since+hourMs), 1), false, "different_bounds", 2},
		{"ends that stay apart", overviewJSON(since, 1, 1), overviewJSON(since+hourMs, 1, 1), false, "different_bounds", 3},
	} {
		reads := 0
		f.routes["/stats/overview"] = func(r *http.Request) (int, string) {
			reads++
			if r.URL.Query().Get("iatas") == "YOW" {
				return 200, c.yow
			}
			return 200, c.got
		}
		env, res := call(t, cs, "beacon_compare", map[string]any{"kind": "areas", "a": "YOW", "b": "GOT"})
		if res.IsError || env.Quality["comparable"] != c.comparable || env.Quality["reason"] != c.reason || strings.Contains(env.Summary, "same hours") != c.comparable {
			t.Errorf("%s: quality %v, %s", c.name, env.Quality, env.Summary)
		}
		if reads != c.reads {
			t.Errorf("%s: %d overview reads, want %d", c.name, reads, c.reads)
		}
		if _, one := env.Scope["since"]; one != (c.reason != "different_bounds") {
			t.Errorf("%s: scope %v", c.name, env.Scope)
		}
		if b := env.Data.(map[string]any)["b"].(map[string]any); b["since"] == nil || b["until"] == nil {
			t.Errorf("%s: b has no bounds of its own: %v", c.name, b)
		}
	}
}

// Two windows nothing is known about are alike, and still nothing to compare.
func TestNothingMeasuredIsNotComparable(t *testing.T) {
	const since = int64(1767225600000)
	all := make([]int64, 24)
	for i := range all {
		all[i] = since + int64(i)*hourMs
	}
	f := newFakeReads()
	f.json("/stats/node-types", `[]`)
	f.json("/stats/overview", overviewJSON(since, 0, 1, all...))
	unknown := fmt.Sprintf(`{"windowStart":%d,"windowEnd":%d,"rolledUntil":%d,"rawFrom":%d,"summary":{"observations":0},"points":[]}`, since, since+24*hourMs, since, since+30*hourMs)
	for _, id := range []string{nodeA, nodeB} {
		f.json("/nodes/"+id, `{"id":"`+id+`"}`)
		f.json("/nodes/"+id+"/activity", unknown)
	}
	srv := newTestServer(t, testConfig(t, nil), f)
	cs := connect(t, srv.URL, "")
	for kind, sides := range map[string][2]string{"areas": {"YOW", "GOT"}, "nodes": {nodeA, nodeB}} {
		env, res := call(t, cs, "beacon_compare", map[string]any{"kind": kind, "a": sides[0], "b": sides[1]})
		if env.Quality["comparable"] != false || env.Quality["reason"] != "no_coverage" || strings.Contains(env.Summary, "same") {
			t.Errorf("%s: %v %s", kind, env.Quality, env.Summary)
		}
		if text := res.Content[0].(*sdk.TextContent).Text; strings.Contains(text, `bservations":0`) {
			t.Errorf("%s: an unmeasured zero in %s", kind, text)
		}
	}
}

// Two windows can agree and still both have lost their beginning.
func TestCompareNodesCarriesALostBeginning(t *testing.T) {
	const since = int64(1767225600000)
	f := newFakeReads()
	for _, id := range []string{nodeA, nodeB} {
		f.json("/nodes/"+id, `{"id":"`+id+`"}`)
		f.json("/nodes/"+id+"/activity", fmt.Sprintf(`{"requestedStart":%d,"windowStart":%d,"windowEnd":%d,"summary":{"observations":0},"points":[]}`, since-60000, since, since+24*hourMs))
	}
	srv := newTestServer(t, testConfig(t, nil), f)
	env, _ := call(t, connect(t, srv.URL, ""), "beacon_compare", map[string]any{"kind": "nodes", "a": nodeA, "b": nodeB})
	act := env.Data.(map[string]any)["a"].(map[string]any)["activity"].(map[string]any)
	if env.Quality["comparable"] != true || act["coverage"] != "partial" || act["requestedSince"] != "2025-12-31T23:59:00Z" || !strings.Contains(strings.Join(env.Notes, " "), "requestedSince") {
		t.Errorf("%v %v %v", env.Quality, act, env.Notes)
	}
}
