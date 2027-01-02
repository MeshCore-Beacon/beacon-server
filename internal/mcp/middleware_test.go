// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestUpstreamFailuresMapToCodes(t *testing.T) {
	cases := []struct {
		status           int
		body, wantStatus string
		wantCode         string
		retry            int
	}{
		{404, `{"error":{"code":"not_found","message":"node not found"}}`, "not_found", "", 0},
		{400, `{"error":{"code":"bad_request","message":"range: max 720h"}}`, "error", codeInvalidArgument, 0},
		{503, `{"error":{"code":"service_unavailable","message":"This page is not available yet. Retry later."}}`, "error", codeUnavailable, 30},
		{503, `{"error":{"code":"deadline_exceeded","message":"too slow"}}`, "error", codeDeadlineExceeded, 30},
		{429, `{"error":{"code":"rate_limited","message":"x"}}`, "error", codeExhausted, 0},
		{500, `{"error":{"code":"internal_server_error","message":"pq: relation secret_table"}}`, "error", codeInternal, 0},
	}
	for _, c := range cases {
		f := newFakeReads()
		f.fail("/nodes/"+nodeA+"/activity", c.status, c.body)
		srv := newTestServer(t, testConfig(t, nil), f)
		env, res := call(t, connect(t, srv.URL, ""), "beacon_get_node_history", map[string]any{"kind": "activity", "node": nodeA})
		if env.Status != c.wantStatus {
			t.Errorf("%d: status %q, want %q", c.status, env.Status, c.wantStatus)
			continue
		}
		if c.wantCode == "" {
			if res.IsError {
				t.Errorf("%d: not_found must not be an error", c.status)
			}
			continue
		}
		if !res.IsError || env.Error == nil || env.Error.Code != c.wantCode || env.Error.RetryAfter != c.retry {
			t.Errorf("%d: error %+v, want code %s retry %d", c.status, env.Error, c.wantCode, c.retry)
		}
		if strings.Contains(env.Error.Message, "secret_table") {
			t.Errorf("%d: an internal message leaked", c.status)
		}
	}
}

func TestBadArgumentsAreRejectedBeforeAnyRead(t *testing.T) {
	f := newFakeReads()
	srv := newTestServer(t, testConfig(t, nil), f)
	cs := connect(t, srv.URL, "")
	cases := map[string]struct {
		tool string
		args map[string]any
	}{
		"unknown argument": {"beacon_search_nodes", map[string]any{"admin": true}},
		"limit too high":   {"beacon_search_nodes", map[string]any{"limit": 51}},
		"bad enum":         {"beacon_search_nodes", map[string]any{"type": "gateway"}},
		"two areas":        {"beacon_search_nodes", map[string]any{"iata": "YOW", "region": "east"}},
		"bad iata":         {"beacon_search_nodes", map[string]any{"iata": "YOW&regionId=1"}},
		"bad time":         {"beacon_search_packets", map[string]any{"since": "yesterday-ish"}},
		"reversed window":  {"beacon_get_network_stats", map[string]any{"kind": "series", "since": "1h", "until": "2h"}},
		"bad cursor":       {"beacon_search_nodes", map[string]any{"cursor": "bGltaXQ9OTk5OQ"}}, // limit=9999
		"missing required": {"beacon_get_node", map[string]any{}},
		"bad hash":         {"beacon_get_packet", map[string]any{"hash": "../admin"}},
		"bad path key":     {"beacon_get_route_evidence", map[string]any{"iata": "YOW", "pathKey": "../../x"}},
	}
	for name, c := range cases {
		env, res := call(t, cs, c.tool, c.args)
		if !res.IsError || env.Error == nil || env.Error.Code != codeInvalidArgument {
			t.Errorf("%s: want INVALID_ARGUMENT, got %q %+v", name, env.Status, env.Error)
		}
	}
	if f.count() != 0 {
		t.Errorf("%d reads were made for invalid calls", f.count())
	}
}

func TestOversizedAnswerBecomesAnError(t *testing.T) {
	f := newFakeReads()
	f.json("/stats/signal", `{"since":1767225600000,"until":1767229200000,"pad":[`+strings.TrimSuffix(strings.Repeat(`"`+strings.Repeat("y", 300)+`",`, 400), ",")+`]}`)
	srv := newTestServer(t, testConfig(t, nil), f)
	env, res := call(t, connect(t, srv.URL, ""), "beacon_get_network_stats", map[string]any{"kind": "signal"})
	if !res.IsError || env.Error.Code != codeTooLarge {
		t.Errorf("want RESPONSE_TOO_LARGE, got %q", env.Status)
	}
}

func TestBoundedRecorderStopsAtTheLimit(t *testing.T) {
	rec := &boundedRecorder{header: http.Header{}, limit: 10}
	_, _ = rec.Write([]byte("12345678"))
	_, _ = rec.Write([]byte("12345678"))
	if !rec.overflow || rec.body.Len() != 10 {
		t.Errorf("overflow=%v len=%d", rec.overflow, rec.body.Len())
	}
	if _, err := decodeRead(context.Background(), rec); err == nil || err.(*callError).Code != codeTooLarge {
		t.Errorf("want RESPONSE_TOO_LARGE, got %v", err)
	}
}

func TestHandlerPanicBecomesAnError(t *testing.T) {
	h := containPanics(func(context.Context, string, sdk.Request) (sdk.Result, error) { panic("boom") })
	res, err := h(context.Background(), "tools/call", nil)
	if res != nil || err == nil || strings.Contains(err.Error(), "boom") {
		t.Errorf("panic was not contained: %v %v", res, err)
	}
}

// The SDK refuses bad arguments before a handler runs; the answer still has the shape and code of any other.
func TestArgumentsTheSDKRefusesStillGetACode(t *testing.T) {
	f := newFakeReads()
	srv := newTestServer(t, testConfig(t, nil), f)
	cs := connect(t, srv.URL, "")
	for name, c := range map[string]struct {
		tool string
		args map[string]any
	}{
		"missing":      {"beacon_get_node_history", map[string]any{}},
		"wrong type":   {"beacon_get_node_history", map[string]any{"kind": "activity", "node": 5}},
		"unknown":      {"beacon_get_node_history", map[string]any{"kind": "activity", "node": nodeA, "admin": true}},
		"enum":         {"beacon_get_node_history", map[string]any{"kind": "activity", "node": nodeA, "detail": "loud"}},
		"blank":        {"beacon_get_node", map[string]any{"node": "  "}},
		"fraction":     {"beacon_search_nodes", map[string]any{"limit": 1.5}},
		"not a switch": {"beacon_search_nodes", map[string]any{"poller": "maybe"}},
		"huge":         {"beacon_search_nodes", map[string]any{"name": strings.Repeat("x", maxArguments)}},
	} {
		env, res := call(t, cs, c.tool, c.args)
		if !res.IsError || env.Status != "error" || env.Error == nil || env.Error.Code != codeInvalidArgument || env.Error.Message == "" || res.StructuredContent == nil {
			t.Errorf("%s: %+v %+v", name, env, env.Error)
		}
	}
	if f.count() != 0 {
		t.Errorf("%d reads", f.count())
	}
	// Null stands for left out.
	f.json("/nodes", `{"items":[]}`)
	if env, _ := call(t, cs, "beacon_search_nodes", map[string]any{"iata": nil, "limit": nil}); env.Status != "ok" {
		t.Errorf("nulls: %+v", env.Error)
	}
	// So do numbers and switches sent as text, and spaces around a value.
	env, _ := call(t, cs, "beacon_search_nodes", map[string]any{"limit": "7", "poller": "true", "name": " hill "})
	if q := f.last(t).URL.Query(); env.Status != "ok" || q.Get("limit") != "7" || q.Get("poller") != "true" || q.Get("name") != "hill" {
		t.Errorf("text values: %+v %v", env.Error, q)
	}
	if _, err := cs.CallTool(context.Background(), &sdk.CallToolParams{Name: "beacon_nope"}); err == nil {
		t.Error("an unknown tool was called")
	}
}

// An argument the chosen use of a tool does not take is refused, not ignored: the answer would otherwise look
// as if it had been applied.
func TestOptionsThatDoNotApplyAreRefused(t *testing.T) {
	f := newFakeReads()
	srv := newTestServer(t, testConfig(t, nil), f)
	cs := connect(t, srv.URL, "")
	for _, c := range []struct {
		tool, option string
		args         map[string]any
	}{
		{"beacon_get_server_info", "an area", map[string]any{"section": "brokers", "iata": "YOW"}},
		{"beacon_get_server_info", "limit", map[string]any{"limit": 5}},
		{"beacon_get_server_info", "an area", map[string]any{"section": "scopes", "scope": "#bc", "iata": "YOW"}},
		{"beacon_get_node_history", "field", map[string]any{"node": nodeA, "kind": "activity", "field": "batteryMv"}},
		{"beacon_get_node_history", "interval", map[string]any{"node": nodeA, "kind": "activity", "interval": "6h"}},
		{"beacon_get_observer_history", "until", map[string]any{"observer": nodeA, "kind": "telemetry", "until": "1h"}},
		{"beacon_get_observer_history", "interval 5m", map[string]any{"observer": nodeA, "kind": "telemetry", "interval": "5m"}},
		{"beacon_search_observers", "since", map[string]any{"since": "7d"}},
		{"beacon_get_network_stats", "limit", map[string]any{"kind": "series", "limit": 5}},
		{"beacon_get_network_stats", "until", map[string]any{"kind": "scopes", "until": "1h"}},
		{"beacon_get_network_stats", "since", map[string]any{"kind": "node_types", "since": "7d"}},
		{"beacon_compare", "since", map[string]any{"kind": "nodes", "a": nodeA, "b": nodeB, "since": "7d"}},
		{"beacon_compare", "range", map[string]any{"kind": "observers", "a": nodeA, "b": nodeB, "range": "24h"}},
		{"beacon_compare", "iata or region", map[string]any{"kind": "areas", "a": "YOW", "b": "GOT", "iata": "YOW"}},
		{"beacon_search_packets", "observer", map[string]any{"node": nodeA, "observer": nodeB}},
		{"beacon_search_packets", "payloadType", map[string]any{"node": nodeA, "payloadType": "advert"}},
		{"beacon_search_packets", "since", map[string]any{"observer": nodeA, "since": "7d"}},
		{"beacon_search_routes", "hopCount", map[string]any{"iata": "YOW", "from": "ab", "to": "cd", "hopCount": 3}},
		{"beacon_search_routes", "crossArea", map[string]any{"iata": "YOW", "crossArea": true}},
		{"beacon_search_routes", "direction", map[string]any{"iata": "YOW", "direction": "in"}},
		{"beacon_get_traces", "type", map[string]any{"tag": "ab12", "type": "PING"}},
		{"beacon_analyze_area_links", "limit", map[string]any{"areaA": "YOW", "areaB": "GOT", "limit": 5}},
		{"beacon_analyze_area_links", "map", map[string]any{"areaA": "YOW", "areaB": "GOT", "direction": "one_way", "map": true}},
	} {
		env, res := call(t, cs, c.tool, c.args)
		if !res.IsError || env.Error.Code != codeInvalidArgument || !strings.HasPrefix(env.Error.Message, c.option+" does not apply to ") {
			t.Errorf("%s %v: %+v", c.tool, c.args, env.Error)
		}
	}
	if f.count() != 0 {
		t.Errorf("%d reads were made for refused calls", f.count())
	}
}

// A whole number keeps every digit from the client to the read, however it was sent.
func TestLargeNumbersArriveExactly(t *testing.T) {
	f := newFakeReads()
	f.json("/packets/backfill", `[]`)
	srv := newTestServer(t, testConfig(t, nil), f)
	cs := connect(t, srv.URL, "")
	for name, sent := range map[string]any{"number": int64(9007199254740993), "text": " 9007199254740993 ", "whole": json.Number("9007199254740993.0"), "whole as text": "9007199254740993.0"} {
		env, _ := call(t, cs, "beacon_search_packets", map[string]any{"afterObservationId": sent})
		if env.Status != "ok" || f.last(t).URL.Query().Get("afterObservationId") != "9007199254740993" {
			t.Errorf("%s: %+v, read %s", name, env.Error, f.last(t).URL)
		}
	}
	before := f.count()
	for name, sent := range map[string]any{"too large": json.Number("9223372036854775808"), "too large as text": "9223372036854775808", "a fraction": 7.5, "a fraction as text": "7.5", "zero": 0} {
		if env, _ := call(t, cs, "beacon_search_packets", map[string]any{"afterObservationId": sent}); env.Error == nil || env.Error.Code != codeInvalidArgument {
			t.Errorf("%s: %+v", name, env)
		}
	}
	if f.count() != before {
		t.Errorf("%d reads for numbers that were refused", f.count()-before)
	}
}

// PostgreSQL text cannot hold a NUL, so one that got through would fail the read as an internal error.
func TestNULsAreDropped(t *testing.T) {
	f := newFakeReads()
	f.json("/nodes", `{"items":[]}`)
	srv := newTestServer(t, testConfig(t, nil), f)
	cs := connect(t, srv.URL, "")
	env, _ := call(t, cs, "beacon_search_nodes", map[string]any{"name": "Ri\x00dge\x00 "})
	if got := f.last(t).URL.Query().Get("name"); env.Status != "ok" || got != "Ridge" {
		t.Errorf("status %q, name %q", env.Status, got)
	}
	before := f.count()
	if env, _ := call(t, cs, "beacon_get_node", map[string]any{"node": "\x00"}); env.Error == nil || env.Error.Code != codeInvalidArgument || f.count() != before {
		t.Errorf("only a NUL: %+v after %d reads", env, f.count()-before)
	}
}

func TestZeroFalseAndLeftOutStayApart(t *testing.T) {
	f := newFakeReads()
	f.json("/nodes", `{"items":[]}`)
	f.json("/nodes/"+nodeA, `{"id":"`+nodeA+`","neighbors":[{"id":"x"},{"id":"y"}]}`)
	srv := newTestServer(t, testConfig(t, nil), f)
	cs := connect(t, srv.URL, "")
	for want, sent := range map[string]any{"false": false, "true": "true", "": nil} {
		call(t, cs, "beacon_search_nodes", map[string]any{"poller": sent})
		if got := f.last(t).URL.Query().Get("poller"); got != want {
			t.Errorf("poller %v was read as %q", sent, got)
		}
	}
	for want, sent := range map[int]any{0: 0, 1: "1", 2: nil} {
		env, _ := call(t, cs, "beacon_get_node", map[string]any{"node": nodeA, "neighborLimit": sent})
		if got := count(env.Data.(map[string]any)["node"].(map[string]any)["neighbors"]); got != want {
			t.Errorf("neighborLimit %v gave %d neighbors", sent, got)
		}
	}
}

func TestCursorsAreNotEvenedOut(t *testing.T) {
	f := newFakeReads()
	f.json("/nodes", `{"items":[]}`)
	srv := newTestServer(t, testConfig(t, nil), f)
	env, _ := call(t, connect(t, srv.URL, ""), "beacon_search_nodes", map[string]any{"cursor": " " + encodeCursor("pageCursor", "abc") + " "})
	if env.Error == nil || env.Error.Code != codeInvalidArgument || f.count() != 0 {
		t.Errorf("a changed cursor was repaired: %+v, %d reads", env, f.count())
	}
}

// An answer that does not fit its own schema is the server's fault. It also shows what adding a tool takes.
func TestABrokenAnswerIsNotTheCallersFault(t *testing.T) {
	cs := connectInMemory(t, newFakeReads(), func(s *service) {
		addToolReturning(s, "beacon_broken", "Broken", "Answers with something else than it promised.", envelopeOf[nodeActivityData](),
			func(context.Context, struct{}) (*envelope, error) { return &envelope{Data: "text"}, nil })
		addTool(s, "beacon_unreadable", "Unreadable", "Answers with something that is not JSON.",
			func(context.Context, struct{}) (*envelope, error) { return &envelope{Data: func() {}}, nil })
	})
	for _, name := range []string{"beacon_broken", "beacon_unreadable"} {
		res, err := cs.CallTool(context.Background(), &sdk.CallToolParams{Name: name})
		if err != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}
		body, _ := json.Marshal(res.StructuredContent)
		var env envelope
		_ = json.Unmarshal(body, &env)
		if !res.IsError || env.Error == nil || env.Error.Code != codeInternal || env.Error.Message != cannotAnswer {
			t.Errorf("%s: %s", name, body)
		}
	}
}

// What an oversized answer suggests must be something the same kind of call accepts.
func TestAdviceFitsTheCall(t *testing.T) {
	big := `{"since":1767225600000,"until":1767229200000,"points":[` + strings.TrimSuffix(strings.Repeat(`{"t":1767225600000,"readings":1,"batteryMv":4000,"observations":5},`, 3000), ",") +
		`],"hours":[` + strings.TrimSuffix(strings.Repeat(`{"hour":1767225600000,"status":"complete"},`, 3000), ",") + `]}`
	f := newFakeReads()
	for _, path := range []string{"/stats/series", "/stats/signal", "/nodes/" + nodeA + "/telemetry", "/observers/" + nodeA + "/activity", "/traces/ab12"} {
		f.json(path, big)
	}
	srv := newTestServer(t, testConfig(t, nil), f)
	cs := connect(t, srv.URL, "")
	for _, c := range []struct {
		tool      string
		args      map[string]any
		want, not string
	}{
		{"beacon_get_network_stats", map[string]any{"kind": "series", "since": "90d"}, "since", "limit"},
		{"beacon_get_network_stats", map[string]any{"kind": "signal", "detail": "detailed"}, "detail=concise", "limit"},
		{"beacon_get_node_history", map[string]any{"kind": "telemetry", "node": nodeA}, "range", "limit"},
		{"beacon_get_node_history", map[string]any{"kind": "telemetry", "node": nodeA, "detail": "detailed"}, "range", "concise"}, // both are the same
		{"beacon_get_observer_history", map[string]any{"kind": "activity", "observer": nodeA}, "interval", "limit"},
		{"beacon_get_traces", map[string]any{"tag": "ab12"}, "", "limit"},
	} {
		env, res := call(t, cs, c.tool, c.args)
		if !res.IsError || env.Error.Code != codeTooLarge || !strings.Contains(env.Error.Message, c.want) || c.not != "" && strings.Contains(env.Error.Message, c.not) {
			t.Errorf("%s %v: %+v", c.tool, c.args, env.Error)
		}
	}
}

// The limit holds to the byte. This also fails if an SDK upgrade stops leaving the written answer where limitSize looks.
func TestTheSizeLimitIsExact(t *testing.T) {
	pad := 0
	cs := connectInMemory(t, newFakeReads(), func(s *service) {
		addTool(s, "beacon_padded", "Padded", "Answers with as much text as it is told to.",
			func(context.Context, struct{}) (*envelope, error) {
				return &envelope{Data: strings.Repeat("x", pad)}, nil
			})
	})
	ask := func() (string, bool) {
		res, err := cs.CallTool(context.Background(), &sdk.CallToolParams{Name: "beacon_padded"})
		if err != nil {
			t.Fatal(err)
		}
		return res.Content[0].(*sdk.TextContent).Text, res.IsError
	}
	empty, _ := ask()
	pad = resultMaxBytes - len(empty)
	if text, refused := ask(); refused || len(text) != resultMaxBytes {
		t.Errorf("an answer of the largest size: refused %v, %d bytes", refused, len(text))
	}
	pad++
	if text, refused := ask(); !refused || !strings.Contains(text, codeTooLarge) {
		t.Errorf("one byte more: %s", text[:min(len(text), 200)])
	}
}
