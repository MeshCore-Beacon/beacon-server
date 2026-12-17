// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
)

func TestEveryRESTOperationHasAResponseContract(t *testing.T) {
	if len(readContracts) != len(Catalog) {
		t.Fatalf("read contracts: got %d, want %d", len(readContracts), len(Catalog))
	}
	for id, path := range Catalog {
		if _, ok := readContracts[id]; !ok {
			t.Errorf("%s (%s): missing read contract", id, path)
		}
	}
	for _, tc := range []struct {
		path, id string
	}{
		{"/nodes", "nodes.list"},
		{"/nodes/telemetry/latest", "nodes.latestTelemetry"},
		{"/nodes/" + nodeA, "nodes.get"},
		{"/nodes/" + nodeA + "/poller", "nodes.poller"},
		{"/packets/backfill", "packets.backfill"},
		{"/iatas/YOW/border", "iatas.border"},
		{"/scopes/%23bc", "scopes.get"},
	} {
		if got := readOperation(tc.path); got != tc.id {
			t.Errorf("%s: got %s, want %s", tc.path, got, tc.id)
		}
	}
}

func TestRESTBoundaryDistinguishesEmptyMissingAndMalformed(t *testing.T) {
	for _, tc := range []struct {
		path, body, want string
	}{
		{"/nodes", `{"items":[],"hasMore":false}`, ""},
		{"/nodes", `{"items":null,"hasMore":false}`, ""},
		{"/nodes", `{"items":[]}`, "INVALID_UPSTREAM_RESPONSE"},
		{"/nodes", `{}`, "INVALID_UPSTREAM_RESPONSE"},
		{"/nodes", `null`, "UPSTREAM_DATA_MISSING"},
		{"/nodes", `[]`, "INVALID_UPSTREAM_RESPONSE"},
		{"/nodes", `{"items":[],"hasMore":true,"nextCursor":1}`, "INVALID_UPSTREAM_RESPONSE"},
		{"/nodes", `{"items":[{"id":"` + nodeA + `"}],"hasMore":true}`, "INVALID_UPSTREAM_RESPONSE"},
		{"/nodes", `{"items":[{"id":null}],"hasMore":false}`, "INVALID_UPSTREAM_RESPONSE"},
		{"/nodes", `{"items":[{"id":"not-a-uuid"}],"hasMore":false}`, "INVALID_UPSTREAM_RESPONSE"},
		{"/nodes", `{"items":[{"id":"` + nodeA + `","lastSeen":"yesterday"}],"hasMore":false}`, "INVALID_UPSTREAM_RESPONSE"},
		{"/nodes/" + nodeA, `{"id":"` + nodeA + `"}`, ""},
		{"/nodes/" + nodeA, `{"id":"` + nodeB + `"}`, "INVALID_UPSTREAM_RESPONSE"},
		{"/nodes/" + nodeA, `null`, "UPSTREAM_DATA_MISSING"},
		{"/nodes/" + nodeA, `{}`, "INVALID_UPSTREAM_RESPONSE"},
		{"/nodes/" + nodeA + "/activity", `{"summary":{"heard":0},"points":null}`, ""},
		{"/nodes/" + nodeA + "/activity", `{"summary":{"heard":0}}`, "INVALID_UPSTREAM_RESPONSE"},
		{"/scopes", `null`, ""},
		{"/scopes", `["#bc"]`, ""},
		{"/scopes", `[null]`, "INVALID_UPSTREAM_RESPONSE"},
		{"/stats/top-nodes", `[]`, ""},
		{"/stats/top-nodes", `[{}]`, "INVALID_UPSTREAM_RESPONSE"},
		{"/stats/overview", `{"windowHours":24}`, "INVALID_UPSTREAM_RESPONSE"},
		{"/stats/overview", `null`, "UPSTREAM_DATA_MISSING"},
		{"/stats/overview", "", "UPSTREAM_DATA_MISSING"},
		{"/iatas/YOW/border", "", ""},
		{"/iatas/YOW/border", `null`, "UPSTREAM_DATA_MISSING"},
	} {
		raw, err := validateRESTResponse(tc.path, json.RawMessage(tc.body))
		if tc.want == "" {
			if err != nil {
				t.Errorf("%s %s: %v", tc.path, tc.body, err)
			}
			if tc.body == "null" && string(raw) != "[]" {
				t.Errorf("%s: null slice was not normalized: %s", tc.path, raw)
			}
			continue
		}
		var ce *callError
		if !errors.As(err, &ce) || ce.Code != codeInternal || ce.Reason != tc.want {
			t.Errorf("%s %s: got %v, want %s", tc.path, tc.body, err, tc.want)
		}
	}
}

func TestPacketPrefixCannotInferNoMatchFromInvalidBackend(t *testing.T) {
	f := newFakeReads()
	cs := connect(t, newTestServer(t, testConfig(t, nil), f).URL, "")
	for _, raw := range []string{`{}`, `null`, `{"items":[]}`, `{"items":null,"hasMore":true}`} {
		f.json("/packets", raw)
		env, res := call(t, cs, "beacon_get_packet", map[string]any{"hash": "aabb"})
		if !res.IsError || env.Error == nil || env.Error.Code != codeInternal || env.Data != nil {
			t.Fatalf("malformed candidate response became a successful lookup: %+v", env)
		}
	}
	f.json("/packets", `{"items":[],"hasMore":false}`)
	env, res := call(t, cs, "beacon_get_packet", map[string]any{"hash": "aabb"})
	if res.IsError || env.Status != "not_found" {
		t.Fatalf("valid empty page: %+v", env)
	}
	f.fail("/packets", http.StatusNotFound, `{"error":{"code":"not_found","message":"endpoint missing"}}`)
	env, res = call(t, cs, "beacon_get_packet", map[string]any{"hash": "aabb"})
	if !res.IsError || env.Error == nil || env.Error.Code != codeUnavailable {
		t.Fatalf("missing collection endpoint became not_found: %+v", env)
	}
}

func TestStatsSeriesRejectsInvalidHoursBeforeAggregation(t *testing.T) {
	prefix := `{"since":1767225600000,"until":1767232800000,"summary":{"observations":0,"uniquePackets":0},"hours":`
	for _, hours := range []string{
		`[]`,
		`[{"hour":1767225600000,"status":"missing"}]`,
		`[{"hour":1767225600000,"status":"complete"},{"hour":1767229200000,"status":"missing"}]`,
		`[{"hour":1767225600000,"status":"bogus"},{"hour":1767229200000,"status":"missing"}]`,
		`[{"hour":1767225600000,"status":"missing"},{"hour":1767225600000,"status":"missing"}]`,
	} {
		if _, err := validateRESTResponse("/stats/series", json.RawMessage(prefix+hours+"}")); err == nil {
			t.Errorf("accepted malformed series: %s", hours)
		}
	}
	valid := prefix + `[{"hour":1767225600000,"status":"missing","values":null},{"hour":1767229200000,"status":"missing","values":null}]}`
	if _, err := validateRESTResponse("/stats/series", json.RawMessage(valid)); err != nil {
		t.Fatalf("valid explicitly missing hours: %v", err)
	}
}

func TestCompositeAndDynamicReadsRejectMalformedRequiredData(t *testing.T) {
	f := newFakeReads()
	f.json("/stats/overview", `{"since":1767225600000,"until":1767312000000,"windowHours":24,"totalPackets":5,"totalObservations":10}`)
	f.json("/stats/node-types", `[{"nodeType":2,"count":"not a count"}]`)
	cs := connect(t, newTestServer(t, testConfig(t, nil), f).URL, "")
	for _, tc := range []struct {
		name string
		args map[string]any
	}{
		{"beacon_get_network_overview", nil},
		{"beacon_call_operation", map[string]any{"operation": "stats.nodeTypes"}},
	} {
		env, res := call(t, cs, tc.name, tc.args)
		if !res.IsError || env.Error == nil || env.Error.Code != codeInternal || env.Data != nil {
			t.Fatalf("%s inferred successful data: %+v", tc.name, env)
		}
		if strings.Contains(env.Error.Message, "not a count") {
			t.Fatal("upstream content leaked in error")
		}
	}
}

func TestOutputSchemasRejectContradictoryStatusesAndEmptyObjects(t *testing.T) {
	for _, tool := range allTools() {
		validator, err := resolveOutput(tool.name)
		if err != nil {
			t.Fatalf("%s: %v", tool.name, err)
		}
		for _, env := range []*envelope{
			{Status: "ok", Summary: "ok", Data: map[string]any{}},
			{Status: "ok", Summary: "ok", Error: &callError{Code: codeInternal, Message: "failed"}},
			{Status: "error", Error: &callError{Code: "unexpected", Message: "failed"}},
			{Status: "not_found", Summary: "not found", Data: []any{}},
			{Status: "error", Error: &callError{Code: "", Message: "failed"}},
			{Status: "ambiguous", Summary: "choose", Candidates: []map[string]any{{}}},
		} {
			if err := validateStructuredResult(validator, toResult(env)); err == nil {
				t.Errorf("%s accepted contradictory or empty output: %+v", tool.name, env)
			}
		}
	}
}

func TestPageSchemaRequiresUsableContinuation(t *testing.T) {
	validator, err := resolveOutput("beacon_search_nodes")
	if err != nil {
		t.Fatal(err)
	}
	for _, page := range []*pageInfo{
		{HasMore: true},
		{HasMore: false, NextCursor: "unexpected"},
	} {
		env := &envelope{Status: "ok", Summary: "Page.", Data: []any{}, Page: page}
		if err := validateStructuredResult(validator, toResult(env)); err == nil {
			t.Errorf("accepted unusable continuation: %+v", page)
		}
	}
}

func TestSchemaErrorPathNeverQuotesValues(t *testing.T) {
	schema, err := resolveOutputSchema("beacon_get_route_evidence")
	if err != nil {
		t.Fatal(err)
	}
	secret := "upstream-secret-value"
	var value any
	if err := json.Unmarshal([]byte(`{"status":"ok","summary":"x","data":{"route":"`+secret+`","items":[]}}`), &value); err != nil {
		t.Fatal(err)
	}
	err = schema.Validate(&value)
	if err == nil {
		t.Fatal("accepted a route that is not an object")
	}
	// The SDK wraps the validator error in the same way.
	path := schemaErrorPath(fmt.Errorf("validating tool output: %w", err))
	if strings.Contains(path, secret) || !strings.HasPrefix(path, "/") {
		t.Fatalf("logged text is not a bare schema path: %q", path)
	}
}
