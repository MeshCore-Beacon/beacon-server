// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"net/http"
	"reflect"
	"strings"
	"testing"
)

func TestRouteSearchInBothDirections(t *testing.T) {
	f := newFakeReads()
	f.json("/routes/search", `[{"id":1}]`)
	srv := newTestServer(t, testConfig(t, nil), f)
	cs := connect(t, srv.URL, "")
	env, res := call(t, cs, "beacon_search_routes", map[string]any{"iata": "YOW", "from": "ab", "to": "cd", "direction": "either"})
	if res.IsError {
		t.Fatalf("%+v", env.Error)
	}
	data := env.Data.(map[string]any)
	if len(data["out"].([]any)) != 1 || len(data["in"].([]any)) != 1 || f.count() != 3 { // the area list, then a search each way
		t.Errorf("data %v reads %d", data, f.count())
	}
	if env.Page != nil || env.Quality != nil {
		t.Errorf("nothing was cut: %+v %v", env.Page, env.Quality)
	}
	if q := f.last(t).URL.Query(); q.Get("from") != "cd" || q.Get("to") != "ab" {
		t.Errorf("the reverse search was not swapped: %v", q)
	}
	// Each direction says for itself whether it was cut.
	f.routes["/routes/search"] = func(r *http.Request) (int, string) {
		if r.URL.Query().Get("from") == "ab" {
			return 200, `[{"id":1},{"id":2},{"id":3}]`
		}
		return 200, `[{"id":4}]`
	}
	env, _ = call(t, cs, "beacon_search_routes", map[string]any{"iata": "YOW", "from": "ab", "to": "cd", "direction": "either", "limit": 2})
	if env.Page == nil || !env.Page.Truncated || !reflect.DeepEqual(env.Quality, map[string]any{"out": map[string]any{"truncated": true, "total": 3.0, "returned": 2.0}}) {
		t.Errorf("cut one way: page %+v quality %v", env.Page, env.Quality)
	}
}

func TestRouteListSaysWhenItIsCut(t *testing.T) {
	f := newFakeReads()
	f.routes["/routes"] = func(r *http.Request) (int, string) {
		return 200, "[" + strings.TrimSuffix(strings.Repeat(`{"id":1},`, atoi(t, r.URL.Query().Get("limit"))), ",") + "]"
	}
	srv := newTestServer(t, testConfig(t, nil), f)
	env, _ := call(t, connect(t, srv.URL, ""), "beacon_search_routes", map[string]any{"iata": "YOW", "hopCount": 3, "limit": 2})
	if len(env.Data.([]any)) != 2 || env.Page == nil || !env.Page.Truncated || f.last(t).URL.Query().Get("hopCount") != "3" {
		t.Errorf("%d rows, page %+v", len(env.Data.([]any)), env.Page)
	}
}

func TestAreaCarriers(t *testing.T) {
	f := newFakeReads()
	f.json("/routes/carriers", `{"fromIatas":["SEA","PAE"],"toIatas":["YKM"],"hours":48,"packets":40,"senders":9,"medianHops":6,"carriers":[{"hashes":["be","beef"],"packets":30,"share":0.75,"match":"exact","node":{"id":"0d96455c-692a-451a-81d2-9eccc2cd0d02","name":"Ridge"},"pathPosition":0.5}]}`)
	srv := newTestServer(t, testConfig(t, nil), f)
	cs := connect(t, srv.URL, "")
	env, res := call(t, cs, "beacon_analyze_area_links", map[string]any{"direction": "one_way", "areaA": "sea, pae", "areaB": "YKM", "hours": 48})
	if res.IsError {
		t.Fatalf("%+v", env.Error)
	}
	if q := f.last(t).URL.Query(); q.Get("fromIata") != "SEA,PAE" || q.Get("toIata") != "YKM" || q.Get("hours") != "48" || q.Get("limit") != "15" {
		t.Errorf("query: %v", q)
	}
	if !strings.Contains(env.Summary, "40 advert(s) crossed") || !strings.Contains(env.Summary, "75%") {
		t.Errorf("summary: %s", env.Summary)
	}
	f.json("/routes/carriers", `{"packets":0,"carriers":[]}`)
	if env, _ := call(t, cs, "beacon_analyze_area_links", map[string]any{"direction": "one_way", "areaA": "SEA", "areaB": "YKM"}); !strings.Contains(env.Summary, "No advert") {
		t.Errorf("empty summary: %s", env.Summary)
	}
	for _, bad := range []map[string]any{{"areaA": "SEA"}, {"areaA": "not a code", "areaB": "YKM"}, {"areaA": "SEA", "areaB": ""}} {
		bad["direction"] = "one_way"
		if _, res := call(t, cs, "beacon_analyze_area_links", bad); !res.IsError {
			t.Errorf("accepted %v", bad)
		}
	}
}

func TestAnalyzeCrossings(t *testing.T) {
	f := newFakeReads()
	f.json("/routes/crossings", `{"sideA":["PAE","SEA"],"sideB":["YKM"],"since":1,"until":2,"crossingPackets":40,"aToB":25,"bToA":10,"unclearDirection":5,"pathsRead":90,"hopsRead":300,"hopsMatched":100,"hopsMatchedShare":0.333,"packetsWithMatchedPaths":30,"packetsWithCrossingStepSeen":20,"crossingPoints":[{"id":"0d96455c-692a-451a-81d2-9eccc2cd0d02","name":"Stacker","role":"first hop on the far side","packets":12,"share":0.6}],"lastHopsBeforeCrossing":[],"bridges":[],"repeaters":[{"id":"0d96455c-692a-451a-81d2-9eccc2cd0d02","name":"Stacker","side":"B","packets":18,"share":0.6}],"shareOf":{"crossingPoints":"packetsWithCrossingStepSeen","bridges":"packetsWithCrossingStepSeen","repeaters":"packetsWithMatchedPaths"},"map":{"nodes":[],"links":[{"from":"0d96455c-692a-451a-81d2-9eccc2cd0d02","to":"0d96455c-692a-451a-81d2-9eccc2cd0d03","packets":3,"crossing":true}]},"notes":["method","not proof that it is essential"]}`)
	srv := newTestServer(t, testConfig(t, nil), f)
	cs := connect(t, srv.URL, "")
	env, res := call(t, cs, "beacon_analyze_area_links", map[string]any{"areaA": "sea, pae", "areaB": " ykm ", "hours": 6})
	if res.IsError {
		t.Fatalf("%+v", env.Error)
	}
	if q := f.last(t).URL.Query(); q.Get("sideA") != "SEA,PAE" || q.Get("sideB") != "YKM" || q.Get("hours") != "6" {
		t.Errorf("query: %v", q)
	}
	want := `40 packet(s) were heard on both sides (25 from areaA, 10 from areaB, 5 unclear); 33% of hops could be matched to one repeater. Most often on crossing paths: "Stacker" (60%).`
	if env.Summary != want {
		t.Errorf("summary: %s", env.Summary)
	}
	data, _ := env.Data.(map[string]any)
	if _, ok := data["notes"]; ok {
		t.Error("notes stayed in data")
	}
	if _, ok := data["map"]; ok || data["mapAvailable"] == nil {
		t.Errorf("the map came without being asked for: %v", data)
	}
	if len(env.Notes) != 3 || env.Notes[1] != "not proof that it is essential" || env.Notes[2] != untrustedNote {
		t.Errorf("notes: %v", env.Notes)
	}
	env, _ = call(t, cs, "beacon_analyze_area_links", map[string]any{"areaA": "SEA", "areaB": "YKM", "map": true})
	if data, _ := env.Data.(map[string]any); data["map"] == nil || data["mapAvailable"] != nil {
		t.Errorf("no map when asked: %v", env.Data)
	}
	if q := f.last(t).URL.Query(); q.Get("hours") != "24" {
		t.Errorf("default hours: %v", q)
	}
	f.json("/routes/crossings", `{"crossingPackets":0,"repeaters":[],"notes":[]}`)
	if env, _ := call(t, cs, "beacon_analyze_area_links", map[string]any{"areaA": "SEA", "areaB": "YKM"}); env.Summary != "No flood packet was heard on both sides in the window." {
		t.Errorf("empty summary: %s", env.Summary)
	}
	for _, bad := range []map[string]any{{"areaA": "SEA"}, {"areaA": "", "areaB": "YKM"}, {"areaA": "not a code", "areaB": "YKM"}, {"areaA": "SEA", "areaB": "YKM", "hours": 73}} {
		if _, res := call(t, cs, "beacon_analyze_area_links", bad); !res.IsError {
			t.Errorf("accepted %v", bad)
		}
	}
}

func TestRepeaterReach(t *testing.T) {
	const id = "0d96455c-692a-451a-81d2-9eccc2cd0d02"
	f := newFakeReads()
	f.json("/nodes/"+id, `{"id":"`+id+`","name":"Powerline Trail"}`)
	f.json("/nodes/"+id+"/reach", `{"node":{"id":"`+id+`","name":"Powerline Trail"},"since":1,"until":2,"hashSizesUsed":[2,3],"packets":12,"hearings":40,"farthestKm":181.4,"hopHistogram":[{"hops":1,"packets":12,"hearings":20}],"areas":[{"iata":"SEA","packets":12,"minHops":1,"medianHops":2,"km":4.2},{"iata":"YKM","packets":3,"minHops":4,"medianHops":5,"km":180}],"directions":[{"direction":"SE","observer":{"id":"0d96455c-692a-451a-81d2-9eccc2cd0d03","name":"ykm","iata":"YKM","lat":46.6,"lon":-120.5,"km":181.4,"minHops":4,"packets":3}}],"observers":[{"id":"0d96455c-692a-451a-81d2-9eccc2cd0d03","name":"ykm","iata":"YKM","lat":46.6,"lon":-120.5,"km":181.4,"minHops":4,"packets":3}],"notes":["method","limits"]}`)
	srv := newTestServer(t, testConfig(t, nil), f)
	cs := connect(t, srv.URL, "")
	env, res := call(t, cs, "beacon_get_repeater_reach", map[string]any{"node": id, "maxHops": 3})
	if res.IsError {
		t.Fatalf("%+v", env.Error)
	}
	if q := f.last(t).URL.Query(); q.Get("hours") != "24" || q.Get("maxHops") != "3" {
		t.Errorf("query: %v", q)
	}
	if env.Summary != "12 packet(s) went through it first and were heard in 2 area(s); the farthest placed observer was 181 km away." {
		t.Errorf("summary: %s", env.Summary)
	}
	data, _ := env.Data.(map[string]any)
	if data["observers"] != nil || data["directions"] == nil || data["notes"] != nil {
		t.Errorf("data: %v", data)
	}
	if len(env.Notes) != 3 || env.Notes[2] != untrustedNote {
		t.Errorf("notes: %v", env.Notes)
	}
	env, _ = call(t, cs, "beacon_get_repeater_reach", map[string]any{"node": id, "hours": 48, "map": true})
	if data, _ := env.Data.(map[string]any); data["observers"] == nil {
		t.Errorf("no observers when asked: %v", env.Data)
	}
	if q := f.last(t).URL.Query(); q.Get("hours") != "48" || q.Has("maxHops") {
		t.Errorf("query: %v", q)
	}
	f.json("/nodes/"+id+"/reach", `{"packets":0,"areas":[],"directions":[],"notes":["shared"]}`)
	if env, _ := call(t, cs, "beacon_get_repeater_reach", map[string]any{"node": id}); !strings.Contains(env.Summary, "No flood packet") {
		t.Errorf("empty summary: %s", env.Summary)
	}
	if _, res := call(t, cs, "beacon_get_repeater_reach", map[string]any{"node": id, "maxHops": 64}); !res.IsError {
		t.Error("accepted 64 hops")
	}
}
