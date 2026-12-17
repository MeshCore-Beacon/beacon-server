// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestAdvertisedInputTypesAndLength(t *testing.T) {
	f := newFakeReads()
	f.json("/nodes", `{"items":[],"hasMore":false}`)
	cs := connect(t, newTestServer(t, testConfig(t, nil), f).URL, "")
	for _, tc := range []struct {
		tool string
		args map[string]any
	}{
		{"beacon_search_nodes", map[string]any{"limit": "2"}},
		{"beacon_search_nodes", map[string]any{"poller": "true"}},
		{"beacon_search_nodes", map[string]any{"poller": nil}},
		{"beacon_search_nodes", map[string]any{"name": nil}},
		{"beacon_search_nodes", map[string]any{"limit": 51}},
		{"beacon_search_nodes", map[string]any{"limit": json.Number("1.00000000000000001")}},
		{"beacon_search_packets", map[string]any{"limit": json.Number("1.00000000000000001")}},
		{"beacon_call_operation", map[string]any{"operation": "nodes.neighbors", "parameters": "{}"}},
		{"beacon_get_server_info", map[string]any{"detail": "unknown"}},
		{"beacon_list_areas", map[string]any{"search": strings.Repeat("å", 257)}},
		{"beacon_search_nodes", map[string]any{"unknown": true}},
	} {
		env, res := call(t, cs, tc.tool, tc.args)
		if !res.IsError || env.Error == nil || env.Error.Code != codeInvalidArgument {
			t.Errorf("%s: accepted invalid arguments: %+v", tc.tool, env)
		}
	}
	if f.count() != 0 {
		t.Fatal("invalid arguments reached the REST adapter")
	}
	env, res := call(t, cs, "beacon_search_nodes", map[string]any{"name": strings.Repeat("å", 256), "limit": 2, "poller": false})
	if res.IsError || env.Status != "ok" || f.last(t).URL.Query().Get("poller") != "false" {
		t.Fatalf("valid unicode or false value rejected: %+v", env)
	}
	for _, tool := range allTools() {
		if tool.name == "beacon_search_nodes" {
			if got := tool.schema.Properties["cursor"].MaxLength; got == nil || *got != maxCursorLen {
				t.Fatal("cursor length not advertised")
			}
		}
	}
}

func TestMalformedRESTPreservesErrorEnvelope(t *testing.T) {
	f := newFakeReads()
	f.json("/nodes", `{"items":[{"id":123,"name":"private validation fixture"}],"hasMore":false}`)
	cs := connect(t, newTestServer(t, testConfig(t, nil), f).URL, "")
	env, res := call(t, cs, "beacon_search_nodes", nil)
	if !res.IsError || env.Error == nil || env.Error.Code != codeInternal {
		t.Fatalf("malformed output escaped SDK validation: %+v", env)
	}
	if strings.Contains(env.Error.Message, "private validation fixture") {
		t.Fatal("SDK diagnostics leaked upstream data")
	}
}

func TestEntityResolutionRejectsMalformedPages(t *testing.T) {
	for _, raw := range []string{
		`{}`, `null`, `[]`, `{"items":{}}`,
		`{"items":[null]}`, `{"items":[{"id":"bad"}]}`,
		`{"items":[],"hasMore":"false"}`,
	} {
		if _, _, err := decodeEntityPage(json.RawMessage(raw)); err == nil {
			t.Errorf("accepted malformed entity page: %s", raw)
		}
	}
	for _, raw := range []string{`{"items":[],"hasMore":false}`, `{"items":null,"hasMore":false}`} {
		if rows, more, err := decodeEntityPage(json.RawMessage(raw)); err != nil || more || len(rows) != 0 {
			t.Fatalf("valid empty page: %s: %v", raw, err)
		}
	}
}

func TestTimestampConversionAndUnknownSentinel(t *testing.T) {
	for _, detailed := range []bool{false, true} {
		sh, err := shape(json.RawMessage(`{"since":0,"lastAttempt":946684800000,"lastPacketAt":0,"customAt":1767225600000,"clockDriftSeconds":20}`), detailed)
		if err != nil {
			t.Fatal(err)
		}
		row := normalizeToolTimes("", sh.value).(map[string]any)
		if row["since"] != "1970-01-01T00:00:00Z" || row["lastAttempt"] != "2000-01-01T00:00:00Z" || row["lastPacketAt"] != nil || row["customAt"] != json.Number("1767225600000") || row["clockDriftSeconds"] != json.Number("20") {
			t.Fatalf("timestamp contract: %+v", row)
		}
	}
}

func TestDetailedMessageTextAndClippingNotice(t *testing.T) {
	raw := json.RawMessage(`[{"id":1,"content":"first\nsecond\tthird"}]`)
	env, err := respondList(raw, listOptions{Detail: "detailed"}, nil, "messages")
	if err != nil || env.Data.([]any)[0].(map[string]any)["content"] != "first\nsecond\tthird" {
		t.Fatalf("detailed message lost formatting: %+v, %v", env, err)
	}
	body, _ := json.Marshal([]any{map[string]any{"content": strings.Repeat("x", detailedStringMax+1)}})
	env, err = respondList(body, listOptions{Detail: "detailed"}, nil, "messages")
	if err != nil || !strings.Contains(strings.Join(env.Notes, " "), "clipped") {
		t.Fatalf("missing clipping notice: %+v, %v", env, err)
	}
}

func TestAllToolSchemasResolveAndRejectWrongOutput(t *testing.T) {
	for _, tool := range allTools() {
		if tool.err != nil || tool.schema == nil || tool.register == nil {
			t.Fatalf("%s missing typed registration: %v", tool.name, tool.err)
		}
		if _, err := tool.schema.Resolve(nil); err != nil {
			t.Errorf("%s input schema: %v", tool.name, err)
		}
		validator, err := resolveOutput(tool.name)
		if err != nil {
			t.Fatalf("%s output schema: %v", tool.name, err)
		}
		if err := validateStructuredResult(validator, toResult(&envelope{Status: "not_found", Summary: "No match."})); err != nil {
			t.Errorf("%s valid result: %v", tool.name, err)
		}
		if err := validateStructuredResult(validator, toResult(&envelope{Status: "ok"})); err == nil {
			t.Errorf("%s accepted a successful result without data", tool.name)
		}
		if err := validateStructuredResult(validator, toResult(&envelope{Status: "bogus"})); err == nil {
			t.Errorf("%s accepted an invalid output status", tool.name)
		}
	}
	validator, err := resolveOutput("beacon_search_nodes")
	if err != nil {
		t.Fatal(err)
	}
	if err := validateStructuredResult(validator, toResult(&envelope{Status: "ok", Data: map[string]any{"unexpected": true}})); err == nil {
		t.Fatal("accepted object instead of node array")
	}
}

func TestMalformedOriginRejected(t *testing.T) {
	s := &service{}
	r := httptest.NewRequest("POST", "https://beacon.test/mcp", nil)
	for _, origin := range []string{"ftp://beacon.test", "https://user@beacon.test", "https://beacon.test/path", "https://beacon.test?x=1", "https://beacon.test#x"} {
		r.Header.Set("Origin", origin)
		if s.originAllowed(r) {
			t.Errorf("accepted malformed origin: %s", origin)
		}
	}
	r.Header.Set("Origin", "https://beacon.test")
	if !s.originAllowed(r) {
		t.Fatal("rejected same-host HTTPS origin")
	}
}

func TestPhysicalSearchFillsSparsePagesWithoutSkippingMatches(t *testing.T) {
	f := newFakeReads()
	f.json("/iatas", `[{"iata":"YOW"}]`)
	f.json("/iatas/YOW/border", `{"type":"Feature","properties":{},"geometry":{"type":"Polygon","coordinates":[[[-76,45],[-75,45],[-75,46],[-76,46],[-76,45]]]}}`)
	f.routes["/nodes"] = func(r *http.Request) (int, string) {
		q := r.URL.Query()
		switch q.Get("pageCursor") {
		case "":
			if q.Get("limit") != "2" {
				t.Errorf("initial limit: %s", q.Get("limit"))
			}
			return 200, `{"items":[{"id":"` + nodeA + `","lat":44,"lng":-75.5},{"id":"` + nodeB + `","lat":45.5,"lng":-75.5}],"hasMore":true,"nextPageCursor":"p2"}`
		case "p2":
			if q.Get("limit") != "1" {
				t.Errorf("continuation must request only remaining slots: %s", q.Get("limit"))
			}
			return 200, `{"items":[{"id":"00000000-0000-0000-0000-000000000003","lat":45.6,"lng":-75.5}],"hasMore":true,"nextPageCursor":"p3"}`
		case "p3":
			return 200, `{"items":[{"id":"00000000-0000-0000-0000-000000000004","lat":45.7,"lng":-75.5}],"hasMore":false}`
		default:
			t.Errorf("unexpected cursor: %s", q.Get("pageCursor"))
			return 500, "{}"
		}
	}
	cs := connect(t, newTestServer(t, testConfig(t, nil), f).URL, "")
	args := map[string]any{"iata": "YOW", "areaMatch": "located_in", "limit": 2}
	env, res := call(t, cs, "beacon_search_nodes", args)
	if res.IsError || count(env.Data) != 2 || env.Page == nil || !env.Page.HasMore || env.Page.NextCursor == "" || env.Scope["candidatePagesScanned"] != float64(2) {
		t.Fatalf("sparse page: %+v", env)
	}
	args["cursor"] = env.Page.NextCursor
	env, res = call(t, cs, "beacon_search_nodes", args)
	if res.IsError || count(env.Data) != 1 || env.Page == nil || env.Page.HasMore || env.Data.([]any)[0].(map[string]any)["id"] != "00000000-0000-0000-0000-000000000004" {
		t.Fatalf("next page lost or repeated matches: %+v", env)
	}
}

func TestSDKPreservesLargeIntegerOutput(t *testing.T) {
	f := newFakeReads()
	f.json("/nodes/"+nodeA+"/neighbors", `[{"id":"`+nodeB+`","counter":9007199254740993}]`)
	cs := connect(t, newTestServer(t, testConfig(t, nil), f).URL, "")
	_, res := call(t, cs, "beacon_call_operation", map[string]any{
		"operation":  "nodes.neighbors",
		"parameters": map[string]any{"nodeId": nodeA},
	})
	if res.IsError {
		t.Fatalf("large integer result rejected: %+v", res)
	}
	text, ok := res.Content[0].(*sdk.TextContent)
	if !ok || !strings.Contains(text.Text, "9007199254740993") {
		t.Fatalf("large integer lost precision: %+v", res.Content)
	}
}
