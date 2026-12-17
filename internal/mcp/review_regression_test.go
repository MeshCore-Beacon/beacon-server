// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestSingleObjectRejectsMissingOrMalformedData(t *testing.T) {
	for _, raw := range []string{"", "null", "[]", "123", "{}"} {
		if env, err := respondOne(json.RawMessage(raw), false, nil, "detail"); err == nil {
			t.Errorf("accepted %q: %+v", raw, env)
		}
	}
}

func TestPacketCandidatePageRejectsMalformedData(t *testing.T) {
	for _, raw := range []string{
		`{}`, `null`, `[]`, `{"items":{}}`,
		`{"items":[{"packetHash":null}]}`, `{"items":[{"packetHash":"deadbeef"}]}`,
		`{"items":[{"packetHash":"aabbccdd"},{"packetHash":"AABBCCDD"}]}`,
		`{"items":[],"hasMore":true}`,
	} {
		if _, _, err := decodePacketCandidates(json.RawMessage(raw), "aabb"); err == nil {
			t.Errorf("accepted malformed packet page: %s", raw)
		}
	}
	for _, raw := range []string{`{"items":[],"hasMore":false}`, `{"items":[{"packetHash":"aabbccdd"}],"hasMore":false}`} {
		if _, _, err := decodePacketCandidates(json.RawMessage(raw), "aabb"); err != nil {
			t.Errorf("rejected valid packet page: %s: %v", raw, err)
		}
	}
}

func TestBackendErrorsNeverExposeMessages(t *testing.T) {
	for _, status := range []int{400, 404, 422, 429, 500, 503} {
		rec := &boundedRecorder{header: http.Header{}, limit: 1024}
		rec.header.Set("Retry-After", "30")
		rec.WriteHeader(status)
		_, _ = rec.Write([]byte(`{"error":{"code":"unknown","message":"secret driver DSN"}}`))
		_, err := decodeRead(context.Background(), rec)
		if err == nil || strings.Contains(err.Error(), "secret driver DSN") {
			t.Fatalf("status %d: %v", status, err)
		}
	}
}

func TestSameHostOriginRequiresMatchingScheme(t *testing.T) {
	for _, tc := range []struct {
		target, web, origin string
		want                bool
	}{
		{"https://beacon.test/mcp", "", "http://beacon.test", false},
		{"http://beacon.test/mcp", "", "https://beacon.test", false},
		{"https://beacon.test/mcp", "", "https://beacon.test", true},
		{"http://beacon.test/mcp", "https://beacon.test", "https://beacon.test", true},
		{"http://beacon.test/mcp", "https://beacon.test", "http://beacon.test", false},
	} {
		s := &service{webURL: tc.web}
		r := httptest.NewRequest("POST", tc.target, nil)
		r.Header.Set("Origin", tc.origin)
		r.Header.Set("X-Forwarded-Proto", "https")
		if got := s.originAllowed(r); got != tc.want {
			t.Errorf("%+v: got %v", tc, got)
		}
	}
}

func TestOversizeCompactionRetainsPageAndCheckpoint(t *testing.T) {
	rows := make([]any, 50)
	for i := range rows {
		rows[i] = map[string]any{"id": i + 1, "content": strings.Repeat("x", detailedStringMax)}
	}
	n := len(rows)
	env := &envelope{
		Status: "ok", Data: rows, Summary: "50 messages.",
		Page:  &pageInfo{HasMore: true, NextCursor: "unchanged", ReturnedCount: &n},
		Scope: map[string]any{"nextAfterId": 50},
	}
	res := toResult(env)
	if res.IsError {
		t.Fatal("safe compacted page was discarded")
	}
	body := res.StructuredContent.(json.RawMessage)
	if len(body) > resultMaxBytes {
		t.Fatal("size cap exceeded")
	}
	var got envelope
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatal(err)
	}
	if count(got.Data) != 50 || got.Page.NextCursor != "unchanged" || got.Scope["nextAfterId"] != float64(50) || !strings.Contains(strings.Join(got.Notes, " "), "Response size budget") {
		t.Fatalf("compaction changed pagination or failed to disclose: %+v", got)
	}
	if rows[0].(map[string]any)["content"] != strings.Repeat("x", detailedStringMax) {
		t.Fatal("compaction mutated the original response")
	}
}

func TestMultiReadToolReportsClippedText(t *testing.T) {
	f := newFakeReads()
	f.json("/nodes/"+nodeA, `{"id":"`+nodeA+`","name":"`+strings.Repeat("x", 500)+`"}`)
	f.json("/nodes/"+nodeA+"/polling", `{"polled":true}`)
	cs := connect(t, newTestServer(t, testConfig(t, nil), f).URL, "")
	env, res := call(t, cs, "beacon_get_node", map[string]any{"node": nodeA})
	if res.IsError || !strings.Contains(strings.Join(env.Notes, " "), "clipped") {
		t.Fatalf("missing shaping diagnostics: %+v", env)
	}
}

func TestOutputStatusContracts(t *testing.T) {
	validator, err := resolveOutput("beacon_search_nodes")
	if err != nil {
		t.Fatal(err)
	}
	for _, env := range []*envelope{
		{Status: "ok"},
		{Status: "error"},
		{Status: "not_found"},
		{Status: "ambiguous", Summary: "Choose."},
	} {
		if err := validateStructuredResult(validator, toResult(env)); err == nil {
			t.Errorf("accepted incomplete status: %+v", env)
		}
	}
	for _, env := range []*envelope{
		{Status: "ok", Summary: "No matches.", Data: []any{}},
		{Status: "ok", DataOmitted: true, Summary: "Rows omitted."},
		{Status: "error", Error: &callError{Code: codeInternal, Message: "Failed."}},
		{Status: "not_found", Summary: "No match."},
		{Status: "ambiguous", Reason: "CHOICE_DECLINED", Summary: "No selection."},
	} {
		if err := validateStructuredResult(validator, toResult(env)); err != nil {
			t.Errorf("rejected valid status: %+v: %v", env, err)
		}
	}
}
