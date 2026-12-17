// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"
)

func TestContinuationBindsToolFiltersAndRelativeWindow(t *testing.T) {
	f := newFakeReads()
	f.json("/iatas", `[{"iata":"YOW"},{"iata":"YUL"}]`)
	f.json("/packets", `{"items":[{"packetHash":"aabbccdd"}],"hasMore":true,"nextPageCursor":"rest-page"}`)
	cs := connect(t, newTestServer(t, testConfig(t, nil), f).URL, "")
	env, res := call(t, cs, "beacon_search_packets", map[string]any{"iata": "YOW", "since": "24h"})
	if res.IsError || env.Page == nil || env.Page.NextCursor == "" {
		t.Fatalf("first page: %+v", env)
	}
	cursor := env.Page.NextCursor
	since := f.last(t).URL.Query().Get("since")
	if since == "" {
		t.Fatal("missing initial cutoff")
	}
	before := f.count()
	for _, tc := range []struct {
		name string
		args map[string]any
	}{
		{"beacon_search_packets", map[string]any{"iata": "YUL", "since": "24h", "cursor": cursor}},
		{"beacon_search_packets", map[string]any{"iata": "YOW", "since": "48h", "cursor": cursor}},
		{"beacon_search_nodes", map[string]any{"iata": "YOW", "cursor": cursor}},
	} {
		env, res := call(t, cs, tc.name, tc.args)
		if !res.IsError || env.Error == nil || env.Error.Code != codeInvalidArgument {
			t.Fatalf("changed filters accepted: %+v", env)
		}
	}
	if f.count() != before {
		t.Fatal("invalid continuations reached REST")
	}
	env, res = call(t, cs, "beacon_search_packets", map[string]any{"iata": "YOW", "since": "24h", "limit": 1, "detail": "detailed", "cursor": cursor})
	if res.IsError || env.Page == nil || f.last(t).URL.Query().Get("pageCursor") != "rest-page" || f.last(t).URL.Query().Get("since") != since {
		t.Fatalf("valid continuation rejected: %+v", env)
	}
}

func TestContinuationAnchorDoesNotMove(t *testing.T) {
	tl := testTool(t, "beacon_search_messages")
	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	first := testWire(t, &searchMessagesInput{Since: "24h"})
	c, err := prepareContinuation(tl, first, now)
	if err != nil {
		t.Fatal(err)
	}
	env := &envelope{Page: &pageInfo{HasMore: true, NextCursor: "opaque"}}
	if err := c.finish(env); err != nil {
		t.Fatal(err)
	}
	next := testWire(t, &searchMessagesInput{Since: "24h", Cursor: env.Page.NextCursor})
	if _, err := prepareContinuation(tl, next, now.Add(time.Hour)); err != nil || next.str("since") != first.str("since") || next.str("cursor") != "opaque" {
		t.Fatalf("unstable continuation: %v %v", next, err)
	}
	env = &envelope{Page: &pageInfo{HasMore: true}}
	if err := c.finish(env); err == nil {
		t.Fatal("accepted unusable continuation")
	}
}

func TestEmptyPhysicalRegionAndMissingBorder(t *testing.T) {
	f := newFakeReads()
	f.json("/regions", `[{"id":1,"slug":"empty","iatas":[]}]`)
	f.json("/iatas", `[{"iata":"YOW"}]`)
	f.fail("/iatas/YOW/border", http.StatusNoContent, "")
	cs := connect(t, newTestServer(t, testConfig(t, nil), f).URL, "")
	env, res := call(t, cs, "beacon_search_nodes", map[string]any{"region": "empty", "areaMatch": "located_in"})
	if res.IsError || env.Status != "ok" || env.Page == nil || env.Page.HasMore || f.count() != 1 {
		t.Fatalf("empty region: %+v", env)
	}
	env, res = call(t, cs, "beacon_search_nodes", map[string]any{"iata": "YOW", "areaMatch": "located_in"})
	if !res.IsError || env.Error == nil || env.Error.Reason != "AREA_BORDER_MISSING" {
		t.Fatalf("missing border: %+v", env)
	}
}

func TestChannelFiltersRejectedBeforeREST(t *testing.T) {
	f := newFakeReads()
	cs := connect(t, newTestServer(t, testConfig(t, nil), f).URL, "")
	for _, arguments := range []map[string]any{
		{"channelId": 1, "channelHash": "ab"},
		{"channelId": 2147483648},
	} {
		env, res := call(t, cs, "beacon_search_messages", arguments)
		if !res.IsError || env.Error == nil || env.Error.Code != codeInvalidArgument || f.count() != 0 {
			t.Fatalf("invalid channel filters: %+v", env)
		}
	}
}

// A name is a lookup hint, not a stable paging identity.
func TestEntityContinuationPinsResolvedUUID(t *testing.T) {
	f := newFakeReads()
	f.json("/nodes", `{"items":[{"id":"`+nodeA+`","name":"ridge"}],"hasMore":false}`)
	f.json("/nodes/"+nodeA+"/observations", `{"items":[{"id":1,"packetHash":"aabbccdd"}],"hasMore":true,"nextCursor":1}`)
	cs := connect(t, newTestServer(t, testConfig(t, nil), f).URL, "")
	env, res := call(t, cs, "beacon_list_node_packets", map[string]any{"node": "ridge"})
	if res.IsError || env.Page == nil || env.Page.NextCursor == "" {
		t.Fatalf("first page: %+v", env)
	}
	before := f.count()
	env, res = call(t, cs, "beacon_list_node_packets", map[string]any{"node": "ridge", "cursor": env.Page.NextCursor})
	if res.IsError || env.Scope["nodeId"] != nodeA || f.count() != before+1 || f.last(t).URL.Path != "/api/v1/nodes/"+nodeA+"/observations" {
		t.Fatalf("continuation re-resolved entity: %+v", env)
	}
}

func TestInvalidProjectionDoesNotReadREST(t *testing.T) {
	f := newFakeReads()
	cs := connect(t, newTestServer(t, testConfig(t, nil), f).URL, "")
	env, res := call(t, cs, "beacon_search_nodes", map[string]any{"fields": "id,,name"})
	if !res.IsError || env.Error == nil || env.Error.Code != codeInvalidArgument || f.count() != 0 {
		t.Fatalf("invalid projection: %+v, reads=%d", env, f.count())
	}
}

func TestContinuationAfterElicitationUsesOriginalFilters(t *testing.T) {
	tl := testTool(t, "beacon_list_node_packets")
	now := time.Now()
	original := testWire(t, &listNodePacketsInput{Node: "ridge"})
	selected := testWire(t, &listNodePacketsInput{Node: nodeA})
	c, err := prepareContinuation(tl, selected, now, original)
	if err != nil {
		t.Fatal(err)
	}
	env := &envelope{Scope: map[string]any{"nodeId": nodeA}, Page: &pageInfo{HasMore: true, NextCursor: encodeCursor("cursor", "123")}}
	if err := c.finish(env); err != nil {
		t.Fatal(err)
	}
	next := testWire(t, &listNodePacketsInput{Node: "ridge", Cursor: env.Page.NextCursor})
	if _, err := prepareContinuation(tl, next, now); err != nil || next.str("node") != nodeA {
		t.Fatalf("resume: %v, %v", next, err)
	}
}

func TestCursorEncoderRejectsUnusableLength(t *testing.T) {
	value := strings.Repeat("a", maxUpstreamCursorLen)
	q := url.Values{}
	if err := applyCursor(encodeCursor("pageCursor", value), q); err != nil || q.Get("pageCursor") != value {
		t.Fatalf("valid boundary cursor: %v", err)
	}
	if encodeCursor("pageCursor", value+"a") != "" {
		t.Fatal("encoder emitted a cursor the decoder rejects")
	}
}

func TestRegionMembershipChangeInvalidatesContinuation(t *testing.T) {
	f := newFakeReads()
	f.json("/regions", `[{"id":1,"slug":"east","iatas":["YOW","YUL"]}]`)
	f.json("/packets", `{"items":[{"packetHash":"aabbccdd"}],"hasMore":true,"nextPageCursor":"rest-page"}`)
	cs := connect(t, newTestServer(t, testConfig(t, nil), f).URL, "")
	env, res := call(t, cs, "beacon_search_packets", map[string]any{"region": "east"})
	if res.IsError || env.Page == nil || env.Page.NextCursor == "" {
		t.Fatalf("first page: %+v", env)
	}
	cursor := env.Page.NextCursor
	f.json("/regions", `[{"id":1,"slug":"east","iatas":["YUL","YOW"]}]`)
	env, res = call(t, cs, "beacon_search_packets", map[string]any{"region": "east", "cursor": cursor})
	if res.IsError || env.Page == nil {
		t.Fatalf("reordered membership rejected: %+v", env)
	}
	f.json("/regions", `[{"id":1,"slug":"east","iatas":["YOW"]}]`)
	before := f.count()
	env, res = call(t, cs, "beacon_search_packets", map[string]any{"region": "east", "cursor": cursor})
	if !res.IsError || env.Error == nil || env.Error.Code != codeInvalidArgument || f.count() != before+1 {
		t.Fatalf("changed membership accepted or reached packet query: %+v", env)
	}
}

func TestPacketContinuationPinsDefaultUpperBoundAndDisclosesTimestampCursor(t *testing.T) {
	f := newFakeReads()
	f.json("/packets", `{"items":[{"packetHash":"aabbccdd"}],"hasMore":true,"nextCursor":1767225600000}`)
	cs := connect(t, newTestServer(t, testConfig(t, nil), f).URL, "")
	env, res := call(t, cs, "beacon_search_packets", map[string]any{"hashPrefix": "aabb"})
	if res.IsError || env.Page == nil || env.Page.NextCursor == "" || env.Scope["paginationMode"] != "timestamp_only" {
		t.Fatalf("first page: %+v", env)
	}
	until := f.last(t).URL.Query().Get("until")
	if until == "" {
		t.Fatal("missing default upper bound")
	}
	env, res = call(t, cs, "beacon_search_packets", map[string]any{"hashPrefix": "aabb", "cursor": env.Page.NextCursor})
	if res.IsError || f.last(t).URL.Query().Get("until") != until {
		t.Fatalf("changed upper bound: %+v", env)
	}
}

func TestWindowRetainsExplicitEpochAndHistoricalDefault(t *testing.T) {
	q, scope := url.Values{}, map[string]any{}
	if err := window("1970-01-01", "1970-01-02", q, scope, 0, false); err != nil || q.Get("since") != "0" || q.Get("until") != "86400000" {
		t.Fatalf("epoch bounds: %v, %v", q, err)
	}
	q, scope = url.Values{}, map[string]any{}
	if err := window("", "2026-01-02", q, scope, 24*time.Hour, true); err != nil || scope["since"] != "2026-01-01T00:00:00Z" {
		t.Fatalf("historical default: %v, %v", scope, err)
	}
}
