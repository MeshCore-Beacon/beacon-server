// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"maps"
	"net/http"
	"strings"
	"testing"

	"github.com/MeshCore-Beacon/beacon-server/internal/api"
)

func TestCatchUpUsesTheBackfillReads(t *testing.T) {
	f := newFakeReads()
	f.json("/messages/backfill", `[{"id":9,"content":"hi"}]`)
	f.json("/packets/backfill", `[{"packetHash":"aa"}]`)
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

func TestPayloadTypesMatchTheServer(t *testing.T) {
	payloadTypes := []string{}
	for _, v := range inputSchema[searchPacketsInput]().Properties["payloadType"].Enum {
		payloadTypes = append(payloadTypes, v.(string))
	}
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
			return 200, `{"items":[{"packetHash":"` + full + `"}]}`
		case "aa":
			return 400, `{"error":{"code":"bad_request","message":"hashPrefix too short"}}`
		case "aabb":
			return 200, `{"items":[{"packetHash":"` + full + `","payloadTypeName":"advert"},{"packetHash":"aabb000000000000"}]}`
		}
		return 200, `{"items":[]}`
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

func TestPacketsOfOneNodeOrObserver(t *testing.T) {
	f := newFakeReads()
	f.json("/nodes/"+nodeA+"/observations", `{"items":[{"packetHash":"aa"}],"hasMore":false}`)
	f.json("/observers/"+nodeA+"/adverts", `{"items":[{"nodeName":"n"}],"hasMore":false}`)
	srv := newTestServer(t, testConfig(t, nil), f)
	cs := connect(t, srv.URL, "")
	if env, _ := call(t, cs, "beacon_search_packets", map[string]any{"node": nodeA, "limit": 3}); len(env.Data.([]any)) != 1 || env.Scope["nodeId"] != nodeA || f.last(t).URL.Query().Get("limit") != "3" {
		t.Errorf("by node: %+v", env)
	}
	if env, _ := call(t, cs, "beacon_search_packets", map[string]any{"observer": nodeA}); len(env.Data.([]any)) != 1 || env.Scope["observerId"] != nodeA {
		t.Errorf("by observer: %+v", env)
	}
}

func TestTraces(t *testing.T) {
	f := newFakeReads()
	f.json("/traces", `[{"traceTag":"ab12"}]`)
	f.json("/traces/ab12", `{"traceTag":"ab12"}`)
	srv := newTestServer(t, testConfig(t, nil), f)
	cs := connect(t, srv.URL, "")
	if env, _ := call(t, cs, "beacon_get_traces", map[string]any{"type": "PING"}); len(env.Data.([]any)) != 1 || f.last(t).URL.Query().Get("type") != "PING" {
		t.Errorf("list: %+v", env)
	}
	if env, _ := call(t, cs, "beacon_get_traces", map[string]any{"tag": "AB12"}); env.Scope["traceTag"] != "ab12" || env.Data.(map[string]any)["traceTag"] != "ab12" {
		t.Errorf("one: %+v", env)
	}
	if _, res := call(t, cs, "beacon_get_traces", map[string]any{"tag": "../x"}); !res.IsError {
		t.Error("a tag that is not hex was accepted")
	}
}

// One packet heard three times is three rows of a catch-up, and a full answer has no honest way on.
func TestPacketCatchUpIsBounded(t *testing.T) {
	rows := []string{`{"packetHash":"aa","observationCount":3}`, `{"packetHash":"aa","observationCount":3}`, `{"packetHash":"bb","observationCount":1}`, `{"packetHash":"aa","observationCount":3}`}
	f := newFakeReads()
	f.routes["/packets/backfill"] = func(r *http.Request) (int, string) {
		return 200, "[" + strings.Join(rows[:min(len(rows), atoi(t, r.URL.Query().Get("limit")))], ",") + "]"
	}
	srv := newTestServer(t, testConfig(t, nil), f)
	cs := connect(t, srv.URL, "")
	env, _ := call(t, cs, "beacon_search_packets", map[string]any{"afterObservationId": 5, "limit": 3})
	if len(env.Data.([]any)) != 3 || env.Page == nil || !env.Page.Truncated || env.Page.HasMore || env.Page.NextCursor != "" || env.Page.Total != nil {
		t.Errorf("%d rows, page %+v", len(env.Data.([]any)), env.Page)
	}
	if env.Scope["rows"] != "hearings" || !strings.Contains(env.Summary, "3 hearing(s)") || !strings.Contains(env.Summary, "2 different packet(s)") || strings.Contains(env.Summary, "nextCursor") {
		t.Errorf("scope %v, %s", env.Scope, env.Summary)
	}
	if env, _ := call(t, cs, "beacon_search_packets", map[string]any{"afterObservationId": 5, "limit": 4}); len(env.Data.([]any)) != 4 || env.Page != nil {
		t.Errorf("a whole answer: %+v", env.Page)
	}
}

// Each use of the tool says what a row is, and what the area did.
func TestPacketRowsSayWhatTheyAre(t *testing.T) {
	f := newFakeReads()
	f.entities(match("node", nodeA, "Hill", "exact_name", "GOT"), match("observer", nodeB, "Hill", "exact_name", "GOT"))
	f.json("/packets", `{"items":[]}`)
	f.json("/nodes/"+nodeA+"/observations", `{"items":[`+strings.TrimSuffix(strings.Repeat(`{"packetHash":"aa"},`, 19), ",")+`]}`)
	f.json("/observers/"+nodeB+"/adverts", `{"items":[]}`)
	srv := newTestServer(t, testConfig(t, nil), f)
	cs := connect(t, srv.URL, "")
	for _, c := range []struct {
		args       map[string]any
		rows, area string
	}{
		{map[string]any{"iata": "GOT"}, "packets", "which packets are listed: those heard there. observationCount counts hearings everywhere"},
		{map[string]any{"iata": "GOT", "node": "Hill"}, "hearings", "which node is meant, not the data"},
		{map[string]any{"iata": "GOT", "observer": "Hill"}, "adverts heard", "which observer is meant, not the data"},
	} {
		env, _ := call(t, cs, "beacon_search_packets", c.args)
		if env.Scope["rows"] != c.rows || env.Scope["areaLimits"] != c.area {
			t.Errorf("%v: %v", c.args, env.Scope)
		}
		if c.rows == "hearings" && (!strings.HasPrefix(env.Summary, "19 hearing(s)") || !strings.Contains(env.Summary, "1 different packet(s)")) {
			t.Errorf("19 hearings of one packet: %s", env.Summary)
		}
	}
}

// A blank name is not "left out": taking it for that would answer about the whole network instead.
func TestABlankSelectorIsRefused(t *testing.T) {
	f := newFakeReads()
	for _, path := range []string{"/packets", "/traces", "/scopes", "/routes", "/messages", "/channels"} {
		f.json(path, `[]`)
	}
	srv := newTestServer(t, testConfig(t, nil), f)
	cs := connect(t, srv.URL, "")
	for _, c := range []struct {
		tool, read string
		blank      map[string]any
	}{
		{"beacon_search_packets", "/packets", map[string]any{"node": "   ", "limit": 5}},
		{"beacon_search_packets", "/packets", map[string]any{"observer": ""}},
		{"beacon_search_packets", "", map[string]any{"node": " ", "observer": nodeB}},
		{"beacon_search_packets", "", map[string]any{"node": nodeA, "observer": "\t"}},
		{"beacon_get_traces", "/traces", map[string]any{"tag": "  "}},
		{"beacon_get_server_info", "/scopes", map[string]any{"section": "scopes", "scope": " "}},
		{"beacon_search_routes", "/routes", map[string]any{"iata": "YOW", "from": "", "to": " "}},
		{"beacon_search_messages", "/messages", map[string]any{"channelHash": " "}},
		{"beacon_list_channels", "/channels", map[string]any{"hash": "  "}},
		{"beacon_search_packets", "/packets", map[string]any{"hashPrefix": " ", "iata": "YOW"}},
	} {
		before := f.count()
		env, res := call(t, cs, c.tool, c.blank)
		if !res.IsError || env.Error == nil || env.Error.Code != codeInvalidArgument || f.count() != before {
			t.Errorf("%s %v: %q %+v, %d reads", c.tool, c.blank, env.Status, env.Error, f.count()-before)
		}
		if c.read == "" {
			continue
		}
		// Null still means left out.
		for name, v := range c.blank {
			if s, ok := v.(string); ok && strings.TrimSpace(s) == "" {
				c.blank[name] = nil
			}
		}
		if env, _ := call(t, cs, c.tool, c.blank); env.Status != "ok" || f.last(t).URL.Path != "/api/v1"+c.read {
			t.Errorf("%s %v: %+v, read %s", c.tool, c.blank, env.Error, f.last(t).URL)
		}
	}
	// A value is read for, without the spaces around it, and a blank filter on free text is still no filter.
	for _, c := range []struct{ tool, name, sent, param, read string }{
		{"beacon_list_channels", "hash", " 1a ", "hash", "1a"},
		{"beacon_search_packets", "hashPrefix", " aabb ", "hashPrefix", "aabb"},
		{"beacon_search_packets", "scope", "  ", "scope", ""},
	} {
		if env, _ := call(t, cs, c.tool, map[string]any{c.name: c.sent}); env.Status != "ok" || f.last(t).URL.Query().Get(c.param) != c.read || f.last(t).URL.Query().Has(c.param) != (c.read != "") {
			t.Errorf("%s %s %q: %+v, read %s", c.tool, c.name, c.sent, env.Error, f.last(t).URL)
		}
	}
}

// Arguments that contradict each other are refused for that, whatever the area is, and before it is looked up.
func TestContradictionsAreRefusedBeforeTheAreaIsRead(t *testing.T) {
	f := newFakeReads()
	srv := newTestServer(t, testConfig(t, nil), f)
	cs := connect(t, srv.URL, "")
	for _, c := range []struct {
		tool string
		args map[string]any
	}{
		{"beacon_search_packets", map[string]any{"afterObservationId": 5, "since": "24h"}},
		{"beacon_search_packets", map[string]any{"afterObservationId": 5, "until": "1h"}},
		{"beacon_search_packets", map[string]any{"afterObservationId": 5, "hashPrefix": "aabb"}},
		{"beacon_search_packets", map[string]any{"afterObservationId": 5, "cursor": "x"}},
		{"beacon_search_messages", map[string]any{"afterId": 5, "channelId": 7}},
		{"beacon_search_messages", map[string]any{"afterId": 5, "channelHash": "1a"}},
		{"beacon_search_messages", map[string]any{"afterId": 5, "since": "24h"}},
		{"beacon_search_messages", map[string]any{"afterId": 5, "cursor": "x"}},
		{"beacon_search_messages", map[string]any{"channelId": 7, "channelHash": "1a"}},
		{"beacon_get_rankings", map[string]any{"metric": "clock_drift", "since": "24h"}},
	} {
		for _, area := range []map[string]any{{}, {"iata": "YOW"}, {"iata": "ZZZ"}, {"region": "east-coast"}} {
			args := maps.Clone(c.args)
			maps.Copy(args, area)
			env, res := call(t, cs, c.tool, args)
			if !res.IsError || env.Error == nil || env.Error.Code != codeInvalidArgument || !strings.Contains(env.Error.Message, "does not apply to") || f.count() != 0 {
				t.Errorf("%s %v: %q %+v, %d reads", c.tool, args, env.Status, env.Error, f.count())
			}
		}
	}
}
