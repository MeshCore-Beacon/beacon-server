// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestSearchBuildsTheQueryAndPages(t *testing.T) {
	f := newFakeReads()
	f.json("/nodes", `{"items":[{"id":"`+nodeA+`","name":"a"}],"hasMore":true,"nextPageCursor":"abc"}`)
	srv := newTestServer(t, testConfig(t, nil), f)
	cs := connect(t, srv.URL, "")
	env, _ := call(t, cs, "beacon_search_nodes", map[string]any{"iata": "yow, yul", "type": "repeater", "poller": true, "limit": 5})
	q := f.last(t).URL.Query()
	if q.Get("iatas") != "YOW,YUL" || q.Get("typeName") != "repeater" || q.Get("poller") != "true" || q.Get("limit") != "5" {
		t.Errorf("query: %v", q)
	}
	if env.Page == nil || !env.Page.HasMore || env.Page.NextCursor == "" || env.Page.Truncated {
		t.Fatalf("page: %+v", env.Page)
	}
	call(t, cs, "beacon_search_nodes", map[string]any{"cursor": env.Page.NextCursor})
	if got := f.last(t).URL.Query().Get("pageCursor"); got != "abc" {
		t.Errorf("cursor was not passed back: %q", got)
	}
}

func TestUnpagedListIsCutAndSaysSo(t *testing.T) {
	f := newFakeReads()
	f.json("/stats/top-nodes", "["+strings.TrimSuffix(strings.Repeat(`{"nodeName":"n"},`, 30), ",")+"]")
	srv := newTestServer(t, testConfig(t, nil), f)
	env, _ := call(t, connect(t, srv.URL, ""), "beacon_get_rankings", map[string]any{"metric": "nodes", "limit": 10})
	if len(env.Data.([]any)) != 10 {
		t.Errorf("want 10 rows, got %d", len(env.Data.([]any)))
	}
	if env.Page == nil || !env.Page.Truncated || env.Page.HasMore || env.Page.NextCursor != "" {
		t.Errorf("a cut list must be marked truncated with no cursor: %+v", env.Page)
	}
}

func TestParseWhen(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	for in, want := range map[string]time.Time{
		"24h": now.Add(-24 * time.Hour), "7d": now.Add(-7 * 24 * time.Hour), "2026-05-31": time.Date(2026, 5, 31, 0, 0, 0, 0, time.UTC),
		"2026-05-31T10:00:00Z": time.Date(2026, 5, 31, 10, 0, 0, 0, time.UTC),
	} {
		got, err := parseWhen("since", in, now)
		if err != nil || got != want.UnixMilli() {
			t.Errorf("%s: got %d %v", in, got, err)
		}
	}
	// Ages that overflow, or reach back before time is counted, are refused; the first moment itself is not.
	for _, bad := range []string{"", "soon", "24", "-5h", "1767225600000", "99999w", "99999d", "1969-12-31"} {
		if _, err := parseWhen("since", bad, now); err == nil {
			t.Errorf("%q was accepted", bad)
		}
	}
}

func TestLongCursorSurvivesTheRoundTrip(t *testing.T) {
	long := strings.Repeat("Ab0-", 125) // 500 characters, near the REST maximum
	f := newFakeReads()
	f.json("/routes/YOW/"+strings.Repeat("a", 32)+"/observations", `{"items":[{"id":1}],"hasMore":true,"nextPageCursor":"`+long+`","route":{"id":7},"windowStart":1767225600123,"windowEnd":1767229200000}`)
	srv := newTestServer(t, testConfig(t, nil), f)
	cs := connect(t, srv.URL, "")
	args := map[string]any{"iata": "YOW", "pathKey": strings.Repeat("a", 32), "range": "168h"}
	env, _ := call(t, cs, "beacon_get_route_evidence", args)
	if env.Page == nil || env.Page.NextCursor == "" {
		t.Fatalf("no cursor: %+v", env)
	}
	if q := f.last(t).URL.Query(); q.Get("range") != "168h" || q.Get("pageCursor") != "" {
		t.Errorf("first page query: %v", q)
	}
	if env.Scope["since"] != "2026-01-01T00:00:00.123Z" || env.Scope["until"] != "2026-01-01T01:00:00Z" || len(env.Notes) != 0 {
		t.Errorf("first page scope %v notes %v", env.Scope, env.Notes)
	}
	// The second page keeps the caller's arguments; the cursor alone carries the window, and the answer says so.
	args["cursor"] = env.Page.NextCursor
	env, res := call(t, cs, "beacon_get_route_evidence", args)
	if res.IsError {
		t.Fatalf("second page: %+v", env.Error)
	}
	if env.Scope["since"] != "2026-01-01T00:00:00.123Z" || len(env.Notes) != 1 || !strings.Contains(env.Notes[0], "cursor") {
		t.Errorf("second page scope %v notes %v", env.Scope, env.Notes)
	}
	q := f.last(t).URL.Query()
	if q.Get("pageCursor") != long || q.Has("range") || q.Has("since") || q.Has("until") {
		t.Errorf("second page query: cursor intact=%v %v", q.Get("pageCursor") == long, q)
	}
}

func TestFullLastPageOfMessagesHasNoNextPage(t *testing.T) {
	f := newFakeReads()
	f.json("/messages", `{"items":[`+strings.TrimSuffix(strings.Repeat(`{"id":5,"content":"hi"},`, 20), ",")+`],"hasMore":false}`)
	srv := newTestServer(t, testConfig(t, nil), f)
	env, _ := call(t, connect(t, srv.URL, ""), "beacon_search_messages", nil)
	if len(env.Data.([]any)) != 20 || env.Page == nil || env.Page.HasMore || env.Page.NextCursor != "" {
		t.Errorf("page: %+v", env.Page)
	}
}

func TestAreaFilters(t *testing.T) {
	f := newFakeReads()
	f.json("/nodes", `{"items":[],"hasMore":false}`)
	srv := newTestServer(t, testConfig(t, nil), f)
	cs := connect(t, srv.URL, "")
	for _, bad := range []map[string]any{{"iata": ","}, {"iata": ""}, {"iata": "  "}, {"region": " "}, {"iata": ", ,"}} {
		before := f.count()
		if env, res := call(t, cs, "beacon_search_nodes", bad); !res.IsError || env.Error.Code != codeInvalidArgument || !strings.HasSuffix(env.Error.Message, " must name at least one area.") {
			t.Errorf("%v: %q %+v", bad, env.Status, env.Error)
		}
		if f.count() != before {
			t.Errorf("%v was read", bad)
		}
	}
	if env, _ := call(t, cs, "beacon_search_nodes", nil); env.Status != "ok" || env.Scope["area"] == nil || f.last(t).URL.Query().Has("iatas") {
		t.Errorf("no area: %+v", env)
	}
	for args, want := range map[string][]string{"iata=ZZZ": {"ZZZ"}, "iata=GOT,ZZZ": {"ZZZ"}, "region=nowhere": {"nowhere"}} {
		k, v, _ := strings.Cut(args, "=")
		env, res := call(t, cs, "beacon_search_nodes", map[string]any{k: v})
		if env.Status != "not_found" || env.Reason != "unknown_area" || !slices.Equal(env.UnknownAreas, want) || res.IsError || strings.Contains(env.Summary, "rows") {
			t.Errorf("%s: %+v", args, env)
		}
	}
	// A known area without traffic is an empty answer.
	if env, _ := call(t, cs, "beacon_search_nodes", map[string]any{"iata": "sto"}); env.Status != "ok" || len(env.Data.([]any)) != 0 {
		t.Errorf("quiet area: %+v", env)
	}
	// A region's own spelling is used whatever the case given.
	call(t, cs, "beacon_search_nodes", map[string]any{"region": "EAST-coast"})
	if got := f.last(t).URL.Query().Get("region"); got != "east-coast" {
		t.Errorf("region %q", got)
	}
}

// The server caches its list of areas, so a new one can have traffic before the list names it.
func TestANewAreaWorksBeforeItIsListed(t *testing.T) {
	f := newFakeReads()
	f.json("/nodes", `{"items":[],"hasMore":false}`)
	f.json("/iatas/NEW", `{"iata":"NEW"}`)
	f.json("/stats/overview", `{}`)
	f.json("/stats/node-types", `[]`)
	srv := newTestServer(t, testConfig(t, nil), f)
	cs := connect(t, srv.URL, "")
	if env, _ := call(t, cs, "beacon_search_nodes", map[string]any{"iata": "GOT,new"}); env.Status != "ok" || f.last(t).URL.Query().Get("iatas") != "GOT,NEW" {
		t.Errorf("%+v, read %s", env, f.last(t).URL)
	}
	if env, _ := call(t, cs, "beacon_compare", map[string]any{"kind": "areas", "a": "new", "b": "GOT"}); env.Status != "ok" || env.Scope["a"] != "NEW" {
		t.Errorf("compare: %+v", env)
	}
	// A list of wrong codes may not use up the call's reads.
	if env, _ := call(t, cs, "beacon_search_nodes", map[string]any{"iata": "AAA,BBB,CCC,DDD,EEE,FFF,GGG,HHH,III"}); env.Status != "not_found" || len(env.UnknownAreas) != 9 {
		t.Errorf("unknown: %+v", env)
	}
	f.fail("/iatas/ODD", http.StatusServiceUnavailable, `{}`)
	if env, _ := call(t, cs, "beacon_search_nodes", map[string]any{"iata": "ODD"}); env.Error == nil || env.Error.Code != codeUnavailable {
		t.Errorf("a lookup that failed: %+v", env)
	}
}

// The reads match names with ILIKE, and radio names do hold underscores.
func TestNameFiltersAreLiteral(t *testing.T) {
	f := newFakeReads()
	for _, path := range []string{"/nodes", "/observers", "/observers/directory"} {
		f.json(path, `{"items":[]}`)
	}
	srv := newTestServer(t, testConfig(t, nil), f)
	cs := connect(t, srv.URL, "")
	for tool, more := range map[string]map[string]any{"beacon_search_nodes": {}, "beacon_search_observers": {}, "beacon_search_observers ": {"traffic": true}} {
		more["name"] = `SE_50%\`
		call(t, cs, strings.TrimSpace(tool), more)
		if got := f.last(t).URL.Query().Get("name"); got != `SE\_50\%\\` {
			t.Errorf("%s: %s", tool, got)
		}
	}
}

func TestWindowErrorsAskForNoEpochTimes(t *testing.T) {
	f := newFakeReads()
	f.fail("/stats/signal", http.StatusBadRequest, `{"error":{"code":"bad_request","message":"since and until must be epoch milliseconds between 0 and 253402300799999, with a positive window of at most 30 days"}}`)
	srv := newTestServer(t, testConfig(t, nil), f)
	env, _ := call(t, connect(t, srv.URL, ""), "beacon_get_network_stats", map[string]any{"kind": "signal", "since": "45d"})
	if env.Error == nil || env.Error.Code != codeInvalidArgument || env.Error.Message != "since and until need a positive window of at most 30 days" {
		t.Errorf("%+v", env.Error)
	}
}

func TestWindowsShowWhatWasCovered(t *testing.T) {
	f := newFakeReads()
	f.json("/stats/top-nodes", `[]`)
	f.json("/stats/series", `{"since":1767225600000,"until":1767232800000,"revision":4,"hours":[{"hour":1767225600000,"status":"complete"},{"hour":1767229200000,"status":"missing"}]}`)
	f.json("/observers/"+nodeA+"/activity", `{"windowStart":1767225600000,"windowEnd":1767229200000,"range":"1h","points":[]}`)
	srv := newTestServer(t, testConfig(t, nil), f)
	cs := connect(t, srv.URL, "")
	env, _ := call(t, cs, "beacon_get_rankings", map[string]any{"metric": "nodes", "since": "2026-01-01T10:40:00Z"})
	if env.Scope["since"] != "2026-01-01T10:00:00Z" || env.Scope["requestedSince"] != "2026-01-01T10:40:00Z" {
		t.Errorf("rankings scope %v", env.Scope)
	}
	env, _ = call(t, cs, "beacon_get_rankings", map[string]any{"metric": "nodes"})
	if got, err := time.Parse(time.RFC3339, fmt.Sprint(env.Scope["since"])); err != nil || time.Since(got) < 7*24*time.Hour || time.Since(got) > 7*24*time.Hour+time.Hour || env.Scope["requestedSince"] != nil {
		t.Errorf("default rankings scope %v", env.Scope)
	}
	env, _ = call(t, cs, "beacon_get_network_stats", map[string]any{"kind": "series", "since": "2026-01-01T00:20:00Z", "until": "2026-01-01T02:20:00Z"})
	if env.Scope["since"] != "2026-01-01T00:00:00Z" || env.Scope["requestedUntil"] != "2026-01-01T02:20:00Z" || env.Quality["completeHours"] != 1.0 {
		t.Errorf("series scope %v quality %v", env.Scope, env.Quality)
	}
	until := time.Now().Add(-time.Hour).UTC().Format(time.RFC3339)
	env, _ = call(t, cs, "beacon_get_observer_history", map[string]any{"kind": "activity", "observer": nodeA, "until": until})
	if env.Scope["until"] != "2026-01-01T01:00:00Z" || env.Scope["requestedUntil"] != until {
		t.Errorf("observer activity scope %v", env.Scope)
	}
}

// The Unix epoch is a time like any other, not an argument left out.
func TestTheEpochIsABound(t *testing.T) {
	f := newFakeReads()
	f.json("/packets", `{"items":[]}`)
	f.json("/stats/top-nodes", `[]`)
	srv := newTestServer(t, testConfig(t, nil), f)
	cs := connect(t, srv.URL, "")
	env, _ := call(t, cs, "beacon_search_packets", map[string]any{"since": "1970-01-01", "until": "1970-01-02"})
	if q := f.last(t).URL.Query(); q.Get("since") != "0" || q.Get("until") != "86400000" || env.Scope["since"] != "1970-01-01T00:00:00Z" {
		t.Errorf("since: %v %v", q, env.Scope)
	}
	env, _ = call(t, cs, "beacon_search_packets", map[string]any{"until": "1970-01-01"})
	if q := f.last(t).URL.Query(); q.Get("until") != "0" || q.Has("since") || env.Scope["until"] != "1970-01-01T00:00:00Z" {
		t.Errorf("until: %v %v", q, env.Scope)
	}
	before := f.count()
	if env, _ := call(t, cs, "beacon_search_packets", map[string]any{"since": "1970-01-02", "until": "1970-01-01"}); env.Error == nil || f.count() != before {
		t.Errorf("a window that ends at the epoch before it starts: %+v", env)
	}
	env, _ = call(t, cs, "beacon_get_rankings", map[string]any{"metric": "nodes", "since": "1970-01-01"})
	if q := f.last(t).URL.Query(); q.Get("since") != "0" || env.Scope["since"] != "1970-01-01T00:00:00Z" {
		t.Errorf("rankings: %v %v", q, env.Scope)
	}
}
