// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"context"
	"net/http"
	"strings"
	"testing"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/MeshCore-Beacon/beacon-server/internal/api"
)

func TestCompareAreasTellsCodesFromRegions(t *testing.T) {
	f := newFakeReads()
	f.json("/iatas", `[{"iata":"YOW"},{"iata":"YUL"}]`)
	f.json("/regions", `[{"slug":"east-coast","id":1,"iatas":["YUL"]}]`)
	f.json("/stats/overview", `{"since":1767225600000,"until":1767312000000,"windowHours":24,"totalPackets":5,"totalObservations":10}`)
	f.json("/stats/node-types", `[]`)
	srv := newTestServer(t, testConfig(t, nil), f)
	env, res := call(t, connect(t, srv.URL, ""), "beacon_compare_areas", map[string]any{"areaA": "yow", "areaB": "east-coast"})
	if res.IsError || env.Scope["areaA"] != "YOW" || env.Scope["areaB"] != "east-coast" {
		t.Fatalf("scope %v error %+v", env.Scope, env.Error)
	}
	var sawCode, sawRegion bool
	for _, r := range f.requests {
		if strings.HasSuffix(r.URL.Path, "/stats/overview") {
			sawCode = sawCode || r.URL.Query().Get("iatas") == "YOW"
			sawRegion = sawRegion || r.URL.Query().Get("region") == "east-coast"
		}
	}
	if !sawCode || !sawRegion {
		t.Errorf("code=%v region=%v", sawCode, sawRegion)
	}
	if env, res := call(t, connect(t, srv.URL, ""), "beacon_compare_areas", map[string]any{"areaA": "YOW", "areaB": "nowhere"}); env.Status != "not_found" || res.IsError {
		t.Errorf("an unknown area: %q", env.Status)
	}
	if env, res := call(t, connect(t, srv.URL, ""), "beacon_compare_areas", map[string]any{"areaA": "YOW", "areaB": "a&iatas=YUL"}); !res.IsError || env.Error.Code != codeInvalidArgument {
		t.Errorf("an area with query characters was accepted")
	}
}

func TestCompareNodes(t *testing.T) {
	f := newFakeReads()
	for _, id := range []string{nodeA, nodeB} {
		f.json("/nodes/"+id, `{"id":"`+id+`","name":"n","neighbors":[{"id":"`+nodeB+`"}]}`)
		f.json("/nodes/"+id+"/activity", `{"summary":{"heard":3},"points":[{"t":1}]}`)
	}
	srv := newTestServer(t, testConfig(t, nil), f)
	env, res := call(t, connect(t, srv.URL, ""), "beacon_compare_nodes", map[string]any{"nodeA": nodeA, "nodeB": nodeB, "range": "168h"})
	if res.IsError {
		t.Fatalf("%+v", env.Error)
	}
	a := env.Data.(map[string]any)["nodeA"].(map[string]any)
	if a["node"].(map[string]any)["neighbors"] != nil || a["activity"].(map[string]any)["points"] != nil || a["activity"].(map[string]any)["summary"] == nil {
		t.Errorf("comparison was not trimmed to summaries: %v", a)
	}
	if f.count() != 4 {
		t.Errorf("want 4 reads, got %d", f.count())
	}
}

func TestRouteSearchInBothDirections(t *testing.T) {
	f := newFakeReads()
	f.json("/iatas", `[{"iata":"YOW"}]`)
	f.json("/routes/search", `[{"id":1}]`)
	srv := newTestServer(t, testConfig(t, nil), f)
	cs := connect(t, srv.URL, "")
	env, res := call(t, cs, "beacon_search_routes", map[string]any{"iata": "YOW", "from": "ab", "to": "cd", "direction": "either"})
	if res.IsError {
		t.Fatalf("%+v", env.Error)
	}
	data := env.Data.(map[string]any)
	if len(data["out"].([]any)) != 1 || len(data["in"].([]any)) != 1 || f.count() != 3 {
		t.Errorf("data %v reads %d", data, f.count())
	}
	if q := f.last(t).URL.Query(); q.Get("from") != "cd" || q.Get("to") != "ab" {
		t.Errorf("the reverse search was not swapped: %v", q)
	}
	if _, res := call(t, cs, "beacon_search_routes", map[string]any{"iata": "YOW", "direction": "in"}); !res.IsError {
		t.Error("direction without from and to was accepted")
	}
}

func TestTelemetryCanBeNarrowedToOneSensorField(t *testing.T) {
	f := newFakeReads()
	f.json("/nodes/"+nodeA+"/telemetry", `{"range":"24h","points":[
		{"t":1767225600000,"readings":2,"batteryMv":4100,"sensors":[{"channel":1,"temperatureC":20.5},{"channel":2,"humidityPct":45.5,"temperatureC":18}]},
		{"t":1767229200000,"readings":1,"batteryMv":4090}]}`)
	srv := newTestServer(t, testConfig(t, nil), f)
	cs := connect(t, srv.URL, "")
	env, _ := call(t, cs, "beacon_get_node_telemetry", map[string]any{"node": nodeA, "metric": "humidityPct", "sensorChannel": 2})
	points := env.Data.(map[string]any)["points"].([]any)
	if len(points) != 1 {
		t.Fatalf("want the one point with humidity on channel 2, got %d", len(points))
	}
	p := points[0].(map[string]any)
	sensors := p["sensors"].([]any)
	if p["batteryMv"] != nil || len(sensors) != 1 || sensors[0].(map[string]any)["humidityPct"] != 45.5 || sensors[0].(map[string]any)["temperatureC"] != nil {
		t.Errorf("point %v", p)
	}
	env, _ = call(t, cs, "beacon_get_node_telemetry", map[string]any{"node": nodeA, "metric": "batteryMv"})
	if n := len(env.Data.(map[string]any)["points"].([]any)); n != 2 {
		t.Errorf("battery: want 2 points, got %d", n)
	}
	env, _ = call(t, cs, "beacon_get_node_telemetry", map[string]any{"node": nodeA, "metric": "pressureHpa"})
	if len(env.Data.(map[string]any)["points"].([]any)) != 0 || !strings.Contains(strings.Join(env.Notes, " "), "not reported") {
		t.Errorf("a field nobody reported: %v %v", env.Data, env.Notes)
	}
	if _, res := call(t, cs, "beacon_get_node_telemetry", map[string]any{"node": nodeA, "metric": "a.b"}); !res.IsError {
		t.Error("a metric that is not a field name was accepted")
	}
}

func TestCatchUpUsesTheBackfillReads(t *testing.T) {
	f := newFakeReads()
	f.json("/iatas", `[{"iata":"YOW"}]`)
	f.json("/messages/backfill", `[{"id":9,"content":"hi"}]`)
	f.json("/packets/backfill", `[{"packetHash":"aabbccdd"}]`)
	srv := newTestServer(t, testConfig(t, nil), f)
	cs := connect(t, srv.URL, "")
	if env, res := call(t, cs, "beacon_search_messages", map[string]any{"afterId": 5, "iata": "YOW"}); res.IsError || len(env.Data.([]any)) != 1 {
		t.Errorf("messages: %+v", env.Error)
	}
	if q := f.last(t).URL.Query(); q.Get("afterId") != "5" || q.Get("iatas") != "YOW" {
		t.Errorf("messages query: %v", q)
	}
	if env, res := call(t, cs, "beacon_search_packets", map[string]any{"afterObservationId": 77, "payloadType": "advert"}); res.IsError || len(env.Data.([]any)) != 1 {
		t.Errorf("packets: %+v", env.Error)
	}
	if q := f.last(t).URL.Query(); q.Get("afterObservationId") != "77" || q.Get("payloadTypeName") != "advert" {
		t.Errorf("packets query: %v", q)
	}
	for tool, args := range map[string]map[string]any{
		"beacon_search_messages": {"afterId": 5, "since": "24h"},
		"beacon_search_packets":  {"afterObservationId": 5, "hashPrefix": "aabb"},
	} {
		if _, res := call(t, cs, tool, args); !res.IsError {
			t.Errorf("%s accepted catch-up together with a search filter", tool)
		}
	}
}

func TestListTools(t *testing.T) {
	f := newFakeReads()
	f.json("/iatas", `[{"iata":"YOW"}]`)
	f.json("/scopes/#bc", `{"name":"#bc"}`)
	f.json("/scopes", `["#bc","#on"]`)
	f.json("/brokers", `[{"name":"mqtt1","connected":true}]`)
	f.json("/brokers/sources", `[{"name":"east"}]`)
	f.json("/observers/directory", `{"items":[{"id":"`+nodeA+`","displayName":"Hill","observationCount":9}],"hasMore":true,"nextCursor":44,"windowStart":1767225600000,"windowEnd":1767229200000}`)
	f.json("/observers/"+nodeA+"/adverts", `{"items":[{"id":1,"nodeName":"n","packetHash":"aabbccdd"}],"hasMore":false}`)
	srv := newTestServer(t, testConfig(t, nil), f)
	cs := connect(t, srv.URL, "")

	if env, _ := call(t, cs, "beacon_list_scopes", map[string]any{"name": "#bc"}); env.Status != "ok" || env.Data.(map[string]any)["name"] != "#bc" {
		t.Errorf("scope detail: %q %v", env.Status, env.Data)
	}
	if env, _ := call(t, cs, "beacon_list_scopes", map[string]any{"iata": "YOW"}); len(env.Data.([]any)) != 2 {
		t.Errorf("scope list: %v", env.Data)
	}
	if _, res := call(t, cs, "beacon_list_scopes", map[string]any{"name": "../admin"}); !res.IsError {
		t.Error("a scope name with a slash was accepted")
	}
	if env, _ := call(t, cs, "beacon_list_brokers", nil); env.Scope["kind"] != "connections" {
		t.Errorf("brokers: %v", env.Scope)
	}
	call(t, cs, "beacon_list_brokers", map[string]any{"kind": "sources"})
	if f.last(t).URL.Path != "/api/v1/brokers/sources" {
		t.Errorf("sources path: %s", f.last(t).URL.Path)
	}
	env, _ := call(t, cs, "beacon_list_observer_directory", map[string]any{"sort": "name", "since": "7d"})
	if env.Page == nil || !env.Page.HasMore || env.Page.NextCursor == "" || env.Scope["windowStart"] != "2026-01-01T00:00:00Z" || len(env.Data.([]any)) != 1 {
		t.Errorf("directory: page %+v scope %v", env.Page, env.Scope)
	}
	// The next page reuses the exact window of the first, whatever the caller's relative since says now.
	call(t, cs, "beacon_list_observer_directory", map[string]any{"sort": "name", "since": "7d", "cursor": env.Page.NextCursor})
	if q := f.last(t).URL.Query(); q.Get("cursor") != "44" || q.Get("since") != "1767225600000" || q.Get("until") != "1767229200000" || q.Get("sort") != "name" {
		t.Errorf("directory second page: %v", q)
	}
	if _, res := call(t, cs, "beacon_list_observer_directory", map[string]any{"cursor": "Y3Vyc29yPTQ0"}); !res.IsError { // cursor=44
		t.Error("a plain cursor without its window was accepted")
	}
	if env, _ := call(t, cs, "beacon_list_observer_adverts", map[string]any{"observer": nodeA}); len(env.Data.([]any)) != 1 {
		t.Errorf("adverts: %v", env.Data)
	}
}

func TestCompletionForAnIATAResource(t *testing.T) {
	f := newFakeReads()
	f.json("/iatas", `[{"iata":"YOW"},{"iata":"YUL"},{"iata":"SEA"}]`)
	f.json("/regions", `[{"slug":"yukon","id":1,"iatas":[]}]`)
	srv := newTestServer(t, testConfig(t, nil), f)
	cs := connect(t, srv.URL, "")
	res, err := cs.Complete(context.Background(), &sdk.CompleteParams{
		Ref: &sdk.CompleteReference{Type: "ref/resource", URI: "beacon://iatas/{iata}"}, Argument: sdk.CompleteParamsArgument{Name: "iata", Value: "y"},
	})
	if err != nil || strings.Join(res.Completion.Values, ",") != "YOW,YUL" {
		t.Errorf("iata completion: %v %v", res, err)
	}
	res, err = cs.Complete(context.Background(), &sdk.CompleteParams{
		Ref: &sdk.CompleteReference{Type: "ref/resource", URI: "beacon://nodes/{id}"}, Argument: sdk.CompleteParamsArgument{Name: "id", Value: "1"},
	})
	if err != nil || len(res.Completion.Values) != 0 {
		t.Errorf("node id completion should be empty: %v %v", res, err)
	}
}

func TestAreaListSaysWhenItIsCut(t *testing.T) {
	f := newFakeReads()
	f.json("/iatas", "["+strings.TrimSuffix(strings.Repeat(`{"iata":"AAA"},`, maxAreas+5), ",")+"]")
	f.json("/regions", `[{"slug":"east","id":1,"iatas":[]}]`)
	srv := newTestServer(t, testConfig(t, nil), f)
	env, res := call(t, connect(t, srv.URL, ""), "beacon_list_areas", nil)
	if res.IsError || len(env.Data.(map[string]any)["iatas"].([]any)) != maxAreas || len(env.Notes) != 1 || !strings.Contains(env.Notes[0], "1005 iatas") {
		t.Errorf("status %q notes %v", env.Status, env.Notes)
	}
}

func TestPayloadTypesMatchTheServer(t *testing.T) {
	for _, name := range payloadTypes {
		if api.PayloadTypeFromString(name) < 0 {
			t.Errorf("the server does not know payload type %q", name)
		}
	}
	// Every type the server names must be offered, so a question about any of them can be asked.
	offered := map[int16]bool{}
	for _, name := range payloadTypes {
		offered[api.PayloadTypeFromString(name)] = true
	}
	for code := int16(0); code <= 0x0F; code++ {
		name := api.PayloadTypeName(code)
		if name == "reserved" || name == "unknown" {
			continue
		}
		if !offered[code] {
			t.Errorf("payload type %d (%s) is not offered", code, name)
		}
	}
}

func TestSearchPacketsByRequestType(t *testing.T) {
	f := newFakeReads()
	f.json("/iatas", `[{"iata":"SEA"}]`)
	f.json("/packets", `{"items":[],"hasMore":false}`)
	srv := newTestServer(t, testConfig(t, nil), f)
	if env, res := call(t, connect(t, srv.URL, ""), "beacon_search_packets", map[string]any{"iata": "SEA", "payloadType": "request"}); res.IsError {
		t.Fatalf("%+v", env.Error)
	}
	if q := f.last(t).URL.Query(); q.Get("payloadTypeName") != "request" || q.Get("iatas") != "SEA" {
		t.Errorf("query: %v", q)
	}
}

func TestGetPacketAcceptsAPrefix(t *testing.T) {
	f := newFakeReads()
	full := "aabbccdd00112233"
	f.json("/packets/"+full, `{"packetHash":"`+full+`","observations":[]}`)
	f.routes["/packets"] = func(r *http.Request) (int, string) {
		switch r.URL.Query().Get("hashPrefix") {
		case "aabbcc":
			return 200, `{"items":[{"packetHash":"` + full + `"}],"hasMore":false}`
		case "aa":
			return 400, `{"error":{"code":"bad_request","message":"hashPrefix too short"}}`
		case "aabb":
			return 200, `{"items":[{"packetHash":"` + full + `","payloadTypeName":"advert"},{"packetHash":"aabb000000000000"}],"hasMore":false}`
		}
		return 200, `{"items":[],"hasMore":false}`
	}
	srv := newTestServer(t, testConfig(t, nil), f)
	cs := connect(t, srv.URL, "")
	for _, in := range []string{full, "AABBCC", " 0xaabbcc… ", "aabbcc..."} {
		env, res := call(t, cs, "beacon_get_packet", map[string]any{"hash": in})
		if res.IsError || env.Status != "ok" || env.Scope["packetHash"] != full {
			t.Errorf("%q: status %q scope %v error %+v", in, env.Status, env.Scope, env.Error)
		}
	}
	if env, res := call(t, cs, "beacon_get_packet", map[string]any{"hash": "aabb"}); env.Status != "ambiguous" || len(env.Candidates) != 2 || res.IsError {
		t.Errorf("two matches: %q %v", env.Status, env.Candidates)
	}
	if env, res := call(t, cs, "beacon_get_packet", map[string]any{"hash": "ffff0000"}); env.Status != "not_found" || res.IsError {
		t.Errorf("no match: %q", env.Status)
	}
	for _, bad := range []string{"../admin", "zz", "abc"} {
		if _, res := call(t, cs, "beacon_get_packet", map[string]any{"hash": bad}); !res.IsError {
			t.Errorf("%q was accepted", bad)
		}
	}
}

func TestAreasCarryCountryAndCanBeFiltered(t *testing.T) {
	f := newFakeReads()
	f.json("/iatas", `[{"iata":"YOW","displayName":"Ottawa"},{"iata":"SEA","displayName":"Seattle"},{"iata":"ZZ9","displayName":"Nowhere"}]`)
	f.json("/regions", `[{"slug":"east","name":"Eastern Ontario","id":1,"iatas":[]}]`)
	srv := newTestServer(t, testConfig(t, nil), f)
	cs := connect(t, srv.URL, "")
	env, _ := call(t, cs, "beacon_list_areas", nil)
	rows := env.Data.(map[string]any)["iatas"].([]any)
	if len(rows) != 3 || rows[0].(map[string]any)["country"] != "CA" || rows[0].(map[string]any)["continent"] != "NA" || rows[1].(map[string]any)["country"] != "US" {
		t.Errorf("rows %v", rows)
	}
	if _, has := rows[2].(map[string]any)["country"]; has {
		t.Error("an unknown code was given a country")
	}
	env, _ = call(t, cs, "beacon_list_areas", map[string]any{"country": "ca"})
	data := env.Data.(map[string]any)
	if len(data["iatas"].([]any)) != 1 || len(data["regions"].([]any)) != 0 {
		t.Errorf("country filter: %v", data)
	}
	env, _ = call(t, cs, "beacon_list_areas", map[string]any{"search": "ONT"})
	data = env.Data.(map[string]any)
	if len(data["iatas"].([]any)) != 0 || len(data["regions"].([]any)) != 1 {
		t.Errorf("search: %v", data)
	}
	if env, _ := call(t, cs, "beacon_list_areas", map[string]any{"country": "JP"}); env.Status != "not_found" {
		t.Errorf("no match: %q", env.Status)
	}
	if _, res := call(t, cs, "beacon_list_areas", map[string]any{"country": "Canada"}); !res.IsError {
		t.Error("a country name was accepted as a code")
	}
}

func TestAreaCarriers(t *testing.T) {
	f := newFakeReads()
	f.json("/iatas", `[{"iata":"SEA","lat":47,"lon":-122},{"iata":"PAE","lat":48,"lon":-122},{"iata":"YKM","lat":46,"lon":-120}]`)
	f.json("/routes/carriers", `{"fromIatas":["SEA","PAE"],"toIatas":["YKM"],"hours":48,"packets":40,"senders":9,"medianHops":6,"carriers":[{"hashes":["be","beef"],"packets":30,"share":0.75,"match":"exact","node":{"id":"0d96455c-692a-451a-81d2-9eccc2cd0d02","name":"Ridge"},"pathPosition":0.5}]}`)
	srv := newTestServer(t, testConfig(t, nil), f)
	cs := connect(t, srv.URL, "")
	env, res := call(t, cs, "beacon_list_area_carriers", map[string]any{"from": "sea, pae", "to": "YKM", "hours": 48})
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
	if env, _ := call(t, cs, "beacon_list_area_carriers", map[string]any{"from": "SEA", "to": "YKM"}); !strings.Contains(env.Summary, "No advert") {
		t.Errorf("empty summary: %s", env.Summary)
	}
	for _, bad := range []map[string]any{{"from": "SEA"}, {"from": "not a code", "to": "YKM"}, {"from": "SEA", "to": ""}} {
		if _, res := call(t, cs, "beacon_list_area_carriers", bad); !res.IsError {
			t.Errorf("accepted %v", bad)
		}
	}
}

func TestAnalyzeCrossings(t *testing.T) {
	f := newFakeReads()
	f.json("/iatas", `[{"iata":"SEA"},{"iata":"PAE"},{"iata":"YKM"}]`)
	f.json("/routes/crossings", `{"sideA":["PAE","SEA"],"sideB":["YKM"],"since":1,"until":2,"crossingPackets":40,"aToB":25,"bToA":10,"unclearDirection":5,"pathsRead":90,"hopsRead":300,"hopsMatched":100,"hopsMatchedShare":0.333,"packetsWithMatchedPaths":30,"packetsWithCrossingStepSeen":20,"crossingPoints":[{"id":"0d96455c-692a-451a-81d2-9eccc2cd0d02","name":"Stacker","role":"first hop on the far side","packets":12,"share":0.6}],"lastHopsBeforeCrossing":[],"bridges":[],"repeaters":[{"id":"0d96455c-692a-451a-81d2-9eccc2cd0d02","name":"Stacker","side":"B","packets":18,"share":0.6}],"shareOf":{"crossingPoints":"packetsWithCrossingStepSeen","bridges":"packetsWithCrossingStepSeen","repeaters":"packetsWithMatchedPaths"},"map":{"nodes":[],"links":[{"from":"0d96455c-692a-451a-81d2-9eccc2cd0d02","to":"0d96455c-692a-451a-81d2-9eccc2cd0d03","packets":3,"crossing":true}]},"notes":["method","not proof that it is essential"]}`)
	srv := newTestServer(t, testConfig(t, nil), f)
	cs := connect(t, srv.URL, "")
	env, res := call(t, cs, "beacon_analyze_crossings", map[string]any{"sideA": "sea, pae", "sideB": " ykm ", "hours": 6})
	if res.IsError {
		t.Fatalf("%+v", env.Error)
	}
	if q := f.last(t).URL.Query(); q.Get("sideA") != "SEA,PAE" || q.Get("sideB") != "YKM" || q.Get("hours") != "6" {
		t.Errorf("query: %v", q)
	}
	want := `40 packet(s) were heard on both sides (25 from side A, 10 from side B, 5 unclear); 33% of hops could be matched to one repeater. Most often on crossing paths: "Stacker" (60%).`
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
	env, _ = call(t, cs, "beacon_analyze_crossings", map[string]any{"sideA": "SEA", "sideB": "YKM", "map": true})
	if data, _ := env.Data.(map[string]any); data["map"] == nil || data["mapAvailable"] != nil {
		t.Errorf("no map when asked: %v", env.Data)
	}
	if q := f.last(t).URL.Query(); q.Get("hours") != "24" {
		t.Errorf("default hours: %v", q)
	}
	f.json("/routes/crossings", `{"crossingPackets":0,"repeaters":[],"notes":[]}`)
	if env, _ := call(t, cs, "beacon_analyze_crossings", map[string]any{"sideA": "SEA", "sideB": "YKM"}); env.Summary != "No flood packet was heard on both sides in the window." {
		t.Errorf("empty summary: %s", env.Summary)
	}
	for _, bad := range []map[string]any{{"sideA": "SEA"}, {"sideA": "", "sideB": "YKM"}, {"sideA": "not a code", "sideB": "YKM"}, {"sideA": "SEA", "sideB": "YKM", "hours": 73}} {
		if _, res := call(t, cs, "beacon_analyze_crossings", bad); !res.IsError {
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
	env, res := call(t, cs, "beacon_repeater_reach", map[string]any{"node": id, "maxHops": 3})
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
	env, _ = call(t, cs, "beacon_repeater_reach", map[string]any{"node": id, "hours": 48, "map": true})
	if data, _ := env.Data.(map[string]any); data["observers"] == nil {
		t.Errorf("no observers when asked: %v", env.Data)
	}
	if q := f.last(t).URL.Query(); q.Get("hours") != "48" || q.Has("maxHops") {
		t.Errorf("query: %v", q)
	}
	f.json("/nodes/"+id+"/reach", `{"packets":0,"areas":[],"directions":[],"notes":["shared"]}`)
	if env, _ := call(t, cs, "beacon_repeater_reach", map[string]any{"node": id}); !strings.Contains(env.Summary, "No flood packet") {
		t.Errorf("empty summary: %s", env.Summary)
	}
	if _, res := call(t, cs, "beacon_repeater_reach", map[string]any{"node": id, "maxHops": 64}); !res.IsError {
		t.Error("accepted 64 hops")
	}
}

func TestPacketPrefixIncompleteCandidatePage(t *testing.T) {
	f := newFakeReads()
	f.json("/packets", `{"items":[{"packetHash":"aabb000000000000"}],"hasMore":true,"nextCursor":1}`)
	cs := connect(t, newTestServer(t, testConfig(t, nil), f).URL, "")
	env, res := call(t, cs, "beacon_get_packet", map[string]any{"hash": "aabb"})
	if res.IsError || env.Status != "ambiguous" || env.Page == nil || !env.Page.Truncated || len(env.Candidates) != 1 {
		t.Fatalf("incomplete packet candidates: %+v", env)
	}
}

func TestRawScopeNameEscapesFragmentWithoutAllowingTraversal(t *testing.T) {
	f := newFakeReads()
	f.json("/scopes/#bc", `{"name":"#bc"}`)
	cs := connect(t, newTestServer(t, testConfig(t, nil), f).URL, "")
	env, res := call(t, cs, "beacon_call_operation", map[string]any{"operation": "scopes.get", "parameters": map[string]any{"name": "#bc"}})
	if res.IsError || env.Status != "ok" || f.last(t).URL.Path != "/api/v1/scopes/#bc" || f.last(t).URL.Fragment != "" {
		t.Fatalf("literal scope name: %+v", env)
	}
	before := f.count()
	for _, name := range []string{".", "..", "../admin"} {
		env, res = call(t, cs, "beacon_call_operation", map[string]any{"operation": "scopes.get", "parameters": map[string]any{"name": name}})
		if !res.IsError || env.Error == nil || env.Error.Code != codeInvalidArgument || f.count() != before {
			t.Fatalf("bad scope path: %+v", env)
		}
	}
}
