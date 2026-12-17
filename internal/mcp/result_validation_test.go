// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestMalformedListResponsesAreNotZeroResults(t *testing.T) {
	for _, raw := range []string{
		`{} {}`,
		`{"items":"wrong"}`,
		`{"items":[],"hasMore":"true"}`,
		`{"items":null,"hasMore":true}`,
		`{"unexpected":[]}`,
		`{"items":[]}`,
		`{"items":[{"id":"x"}],"hasMore":true}`,
	} {
		if env, err := respondList(json.RawMessage(raw), listOptions{}, nil, "row(s)"); err == nil {
			t.Errorf("malformed response accepted: %s: %+v", raw, env)
		}
	}
	for _, raw := range []string{`[]`, `null`, `{"items":null,"hasMore":false}`, `{"items":[],"hasMore":false}`} {
		env, err := respondList(json.RawMessage(raw), listOptions{}, nil, "row(s)")
		if err != nil || count(env.Data) != 0 {
			t.Fatalf("valid empty response rejected: %s: %v", raw, err)
		}
	}
}

func TestAreaSearchRejectsMalformedPage(t *testing.T) {
	f := newFakeReads()
	f.json("/iatas", `[{"iata":"YOW"}]`)
	f.json("/nodes", `{"items":{},"hasMore":false}`)
	cs := connect(t, newTestServer(t, testConfig(t, nil), f).URL, "")
	env, res := call(t, cs, "beacon_search_nodes", map[string]any{"iata": "YOW"})
	if !res.IsError || env.Error == nil || env.Error.Code != codeInternal {
		t.Fatalf("malformed node page accepted: %+v", env)
	}
}

func TestProjectionCanRequestNormallyOmittedFields(t *testing.T) {
	f := newFakeReads()
	f.json("/nodes", `{"items":[{"id":"`+nodeA+`","name":"ridge","metadata":{"custom":7},"rawPayload":"hidden"}],"hasMore":false}`)
	cs := connect(t, newTestServer(t, testConfig(t, nil), f).URL, "")
	env, res := call(t, cs, "beacon_search_nodes", map[string]any{"fields": "metadata,missingField"})
	if res.IsError || count(env.Data) != 1 {
		t.Fatalf("projection: %+v", env)
	}
	row := env.Data.([]any)[0].(map[string]any)
	if row["metadata"] == nil || row["rawPayload"] != nil || row["id"] != nodeA || !strings.Contains(strings.Join(env.Notes, " "), "missingField") {
		t.Fatalf("projection lost data or diagnostics: %+v", env)
	}
	before := f.count()
	env, res = call(t, cs, "beacon_search_nodes", map[string]any{"fields": "metadata", "summaryOnly": true})
	if !res.IsError || env.Error == nil || env.Error.Code != codeInvalidArgument || f.count() != before {
		t.Fatalf("conflicting projection reached REST: %+v", env)
	}
}

func TestMalformedTrafficFiltersAreRejectedBeforeREST(t *testing.T) {
	f := newFakeReads()
	cs := connect(t, newTestServer(t, testConfig(t, nil), f).URL, "")
	for _, tc := range []struct {
		tool string
		args map[string]any
	}{
		{"beacon_search_packets", map[string]any{"hashPrefix": "xyz"}},
		{"beacon_list_channels", map[string]any{"hash": "abcd"}},
		{"beacon_search_routes", map[string]any{"iata": "YOW", "from": "a", "to": "aa"}},
	} {
		env, res := call(t, cs, tc.tool, tc.args)
		if !res.IsError || env.Error == nil || env.Error.Code != codeInvalidArgument || f.count() != 0 {
			t.Fatalf("%s: %+v", tc.tool, env)
		}
	}
}

func TestEntityDetailsRejectMismatchedOrMalformedIdentity(t *testing.T) {
	f := newFakeReads()
	f.json("/nodes/"+nodeA, `{"id":"`+nodeB+`"}`)
	f.json("/observers/"+nodeA, `[]`)
	cs := connect(t, newTestServer(t, testConfig(t, nil), f).URL, "")
	for _, tc := range []struct {
		name string
		args map[string]any
	}{
		{"beacon_get_node", map[string]any{"node": nodeA}},
		{"beacon_diagnose_node", map[string]any{"node": nodeA}},
		{"beacon_get_observer", map[string]any{"observer": nodeA}},
	} {
		env, res := call(t, cs, tc.name, tc.args)
		if !res.IsError || env.Error == nil || env.Error.Code != codeInternal {
			t.Fatalf("%s: %+v", tc.name, env)
		}
	}
}

func TestScopeBreakdownDoesNotRoundLargeCountsOrInventTotals(t *testing.T) {
	env, err := scopeBreakdown([]byte(`[{"name":"#a","packetCount":9007199254740992},{"name":"#z","packetCount":9007199254740993}]`), &getNetworkBreakdownInput{}, map[string]any{})
	if err != nil || env.Data.([]any)[0].(map[string]any)["name"] != "#z" {
		t.Fatalf("scope ordering: %+v, %v", env, err)
	}
	for _, raw := range []string{
		`{}`,
		`[{"name":"#a"}]`,
		`[{"name":"#a","packetCount":"5"}]`,
		`[{"name":"#a","packetCount":5},{"name":"#a","packetCount":6}]`,
	} {
		if _, err := scopeBreakdown([]byte(raw), &getNetworkBreakdownInput{}, map[string]any{}); err == nil {
			t.Fatalf("malformed scope inventory accepted: %s", raw)
		}
	}
}

func TestPhysicalSearchReportsUnsupportedBorderCodeBeforeFetchingBorder(t *testing.T) {
	f := newFakeReads()
	f.json("/iatas", `[{"iata":"AB12"}]`)
	cs := connect(t, newTestServer(t, testConfig(t, nil), f).URL, "")
	env, res := call(t, cs, "beacon_search_nodes", map[string]any{"iata": "AB12", "areaMatch": "located_in"})
	if !res.IsError || env.Error == nil || env.Error.Reason != "AREA_BORDER_MISSING" || f.count() != 1 {
		t.Fatalf("unsupported border code: %+v", env)
	}
}
