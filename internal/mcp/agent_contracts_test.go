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

func TestUnknownAreasDoNotBecomeZeroTraffic(t *testing.T) {
	f := newFakeReads()
	f.json("/iatas", `[{"iata":"YOW","lat":45.3,"lon":-75.6}]`)
	f.json("/regions", `[{"slug":"east","id":1,"iatas":[]}]`)
	cs := connect(t, newTestServer(t, testConfig(t, nil), f).URL, "")
	for _, tc := range []struct {
		tool string
		args map[string]any
	}{
		{"beacon_get_network_overview", map[string]any{"iata": "YOW,XXX"}},
		{"beacon_get_network_overview", map[string]any{"region": "unknown"}},
		{"beacon_list_area_carriers", map[string]any{"from": "YOW", "to": "XXX"}},
		{"beacon_analyze_crossings", map[string]any{"sideA": "YOW", "sideB": "XXX"}},
	} {
		env, _ := call(t, cs, tc.tool, tc.args)
		if env.Status != "not_found" || !strings.Contains(env.Summary, "beacon_list_areas") {
			t.Errorf("%s: want actionable not_found, got %+v", tc.tool, env)
		}
	}
}

func TestScopeBreakdownSortsBeforeLimit(t *testing.T) {
	raw := json.RawMessage(`[{"name":"#a","packetCount":0},{"name":"#b","packetCount":0},{"name":"#z","packetCount":8,"hourly":[1]},{"name":"#y","packetCount":5}]`)
	env, err := scopeBreakdown(raw, &getNetworkBreakdownInput{Limit: ptr(1)}, map[string]any{})
	if err != nil {
		t.Fatal(err)
	}
	rows := env.Data.([]any)
	row := rows[0].(map[string]any)
	if len(rows) != 1 || row["name"] != "#z" || row["hourly"] != nil || env.Page == nil || !env.Page.Truncated || env.Page.TotalCount == nil || *env.Page.TotalCount != 2 {
		t.Fatalf("scope output: %+v", env)
	}
	env, err = scopeBreakdown(raw, &getNetworkBreakdownInput{Limit: ptr(4), IncludeEmpty: ptr(true), IncludeHourly: ptr(true)}, map[string]any{})
	if err != nil || count(env.Data) != 4 || env.Data.([]any)[0].(map[string]any)["hourly"] == nil {
		t.Fatalf("inventory output: %+v %v", env, err)
	}
}

func TestPacketBackfillDoesNotInventCheckpoint(t *testing.T) {
	f := newFakeReads()
	f.routes["/packets/backfill"] = func(r *http.Request) (int, string) {
		q := r.URL.Query()
		if q.Get("limit") != "3" || q.Get("afterObservationId") != "10" {
			t.Errorf("backfill query: %v", q)
		}
		return 200, `[{"packetHash":"aabbccdd"},{"packetHash":"aabbccdd"},{"packetHash":"bbccddee"}]`
	}
	cs := connect(t, newTestServer(t, testConfig(t, nil), f).URL, "")
	env, _ := call(t, cs, "beacon_search_packets", map[string]any{"afterObservationId": 10, "limit": 2})
	if env.Status != "ok" || env.Page == nil || env.Page.HasMore || !env.Page.Truncated || env.Page.NextCursor != "" || count(env.Data) != 2 || env.Scope["continuationAvailable"] != false || env.Scope["additionalRowsExist"] != true {
		t.Fatalf("backfill page: %+v", env)
	}
	for _, v := range env.Data.([]any) {
		if v.(map[string]any)["packetHash"] != "aabbccdd" {
			t.Fatalf("observation rows were not preserved: %+v", env.Data)
		}
	}
}

func TestCoverageAndSignalAverage(t *testing.T) {
	sh, err := shape(json.RawMessage(`{"hours":[{"status":"complete"},{"status":"missing"}],"summary":{"rssiSum":-200,"rssiSamples":2,"snrSamples":0,"snrSum":0}}`), false)
	if err != nil {
		t.Fatal(err)
	}
	env := &envelope{Data: sh.value}
	addSeriesCoverage(env)
	data := env.Data.(map[string]any)
	coverage := data["coverage"].(map[string]any)
	stats := data["summary"].(map[string]any)
	if coverage["status"] != "partial" || coverage["missingHours"] != 1 || stats["rssiAvg"] != float64(-100) || stats["snrAvg"] != nil {
		t.Fatalf("coverage: %+v stats: %+v", coverage, stats)
	}
}

func TestAreaMetadataIncludesStockholmAndAccentSearch(t *testing.T) {
	f := newFakeReads()
	f.json("/iatas", `[{"iata":"STO","displayName":"Stockholms län"},{"iata":"JKG","displayName":"Jönköpings län"}]`)
	f.json("/regions", `[]`)
	cs := connect(t, newTestServer(t, testConfig(t, nil), f).URL, "")
	env, _ := call(t, cs, "beacon_list_areas", map[string]any{"search": "STO", "country": "SE"})
	if env.Status != "ok" {
		t.Fatalf("STO country lookup: %+v", env)
	}
	env, _ = call(t, cs, "beacon_list_areas", map[string]any{"search": "Jonkoping"})
	if env.Status != "ok" {
		t.Fatalf("accent-insensitive lookup: %+v", env)
	}
}

func TestHTTPRetryBodyMatchesHeader(t *testing.T) {
	w := httptest.NewRecorder()
	w.Header().Set("Retry-After", "18")
	httpError(w, http.StatusTooManyRequests, "rate_limited", "Retry later.")
	var body struct {
		Error struct {
			RetryAfter int `json:"retryAfterSeconds"`
		} `json:"error"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil || body.Error.RetryAfter != 18 {
		t.Fatalf("retry body %s: %v", w.Body.String(), err)
	}
}

func TestProgressCountsOnlyCompletedReadsBeforeCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var progress []int
	ctx = context.WithValue(ctx, toolProgressKey{}, &toolProgress{notify: func(_ context.Context, n int) error {
		progress = append(progress, n)
		return nil
	}})
	reportReadProgress(ctx)
	reportReadProgress(ctx)
	cancel()
	reportReadProgress(ctx)
	if len(progress) != 2 || progress[0] != 1 || progress[1] != 2 {
		t.Fatalf("progress: %v", progress)
	}
}

func TestCompareSameCanonicalNode(t *testing.T) {
	f := newFakeReads()
	f.json("/nodes/"+nodeA, `{"id":"`+nodeA+`"}`)
	f.json("/nodes/"+nodeA+"/activity", `{"summary":{"heard":0},"points":[]}`)
	cs := connect(t, newTestServer(t, testConfig(t, nil), f).URL, "")
	env, res := call(t, cs, "beacon_compare_nodes", map[string]any{"nodeA": nodeA, "nodeB": strings.ToUpper(nodeA)})
	if !res.IsError || env.Error == nil || env.Error.Code != codeInvalidArgument || f.count() != 0 {
		t.Fatalf("self comparison: %+v, reads=%d", env, f.count())
	}
}

func TestNodeAreaSearchSeparatesHearingAndLocation(t *testing.T) {
	f := newFakeReads()
	f.json("/iatas", `[{"iata":"YOW","lat":45.3,"lon":-75.6}]`)
	f.json("/iatas/YOW/border", `{"type":"Feature","properties":{},"geometry":{"type":"Polygon","coordinates":[[[-76,45],[-75,45],[-75,46],[-76,46],[-76,45]]]}}`)
	f.routes["/nodes"] = func(r *http.Request) (int, string) {
		outside := `{"id":"` + nodeA + `","name":"heard outside","lat":44,"lng":-75.5,"iatas":[{"iata":"YOW","lastHeard":1767225600000}]}`
		inside := `{"id":"` + nodeB + `","name":"inside","lat":45.5,"lng":-75.5,"iatas":[{"iata":"YUL","lastHeard":1767225600000}]}`
		if r.URL.Query().Get("iatas") == "YOW" {
			return 200, `{"items":[` + outside + `],"hasMore":false}`
		}
		if r.URL.Query().Has("iatas") {
			t.Errorf("physical search must not apply historical hearing prefilter: %v", r.URL.Query())
		}
		return 200, `{"items":[` + outside + `,` + inside + `,{"id":"00000000-0000-0000-0000-000000000003"}],"hasMore":false}`
	}
	cs := connect(t, newTestServer(t, testConfig(t, nil), f).URL, "")
	env, _ := call(t, cs, "beacon_search_nodes", map[string]any{"iata": "YOW"})
	if env.Status != "ok" || count(env.Data) != 1 || env.Data.([]any)[0].(map[string]any)["id"] != nodeA {
		t.Fatalf("heard result: %+v", env)
	}
	env, _ = call(t, cs, "beacon_search_nodes", map[string]any{"iata": "YOW", "areaMatch": "located_in"})
	if env.Status != "ok" || count(env.Data) != 1 || env.Data.([]any)[0].(map[string]any)["id"] != nodeB || env.Scope["unknownPositionRows"] != float64(1) {
		t.Fatalf("physical result: %+v", env)
	}
	env, _ = call(t, cs, "beacon_search_nodes", map[string]any{"iata": "YOW", "heardSince": "2026-01-02"})
	if env.Status != "ok" || count(env.Data) != 0 {
		t.Fatalf("hearing cutoff result: %+v", env)
	}
}

func TestAreaLocalSortRefusesIncompleteCandidateSet(t *testing.T) {
	f := newFakeReads()
	f.json("/iatas", `[{"iata":"YOW"}]`)
	f.json("/nodes", `{"items":[{"id":"`+nodeA+`","iatas":[{"iata":"YOW","lastHeard":1767225600000}]}],"hasMore":true,"nextPageCursor":"more"}`)
	cs := connect(t, newTestServer(t, testConfig(t, nil), f).URL, "")
	env, res := call(t, cs, "beacon_search_nodes", map[string]any{"iata": "YOW", "sort": "lastHeardInArea", "limit": 1})
	if !res.IsError || env.Error == nil || env.Error.Code != codeInvalidArgument {
		t.Fatalf("must not claim global area-local rank from one page: %+v", env)
	}
}

func TestBackfillEmptyDoesNotInventCheckpoint(t *testing.T) {
	env, err := backfillResult(json.RawMessage(`[]`), &searchPacketsInput{AfterObservationId: ptr(0)}, map[string]any{})
	if err != nil || env.Page == nil || env.Page.HasMore || env.Page.Truncated || env.Page.NextCursor != "" || env.Scope["continuationAvailable"] != false || env.Scope["additionalRowsExist"] != false {
		t.Fatalf("empty backfill: %+v, %v", env, err)
	}
}

func TestAreaComparisonRejectsEquivalentMembership(t *testing.T) {
	f := newFakeReads()
	f.json("/iatas", `[{"iata":"YOW"}]`)
	f.json("/regions", `[{"id":1,"slug":"east","iatas":["YOW"]}]`)
	f.json("/stats/overview", `{"since":1767225600000,"until":1767312000000,"windowHours":24,"totalPackets":5,"totalObservations":10}`)
	f.json("/stats/node-types", `[]`)
	cs := connect(t, newTestServer(t, testConfig(t, nil), f).URL, "")
	env, res := call(t, cs, "beacon_compare_areas", map[string]any{"areaA": "YOW", "areaB": "EAST"})
	if !res.IsError || env.Error == nil || env.Error.Code != codeInvalidArgument || f.count() != 2 {
		t.Fatalf("equivalent area comparison: %+v, reads=%d", env, f.count())
	}
}

func TestRawUnknownAreaAndMissingPosition(t *testing.T) {
	f := newFakeReads()
	f.json("/iatas", `[{"iata":"YOW","lat":45.3,"lon":-75.6},{"iata":"YUL"}]`)
	cs := connect(t, newTestServer(t, testConfig(t, nil), f).URL, "")
	env, _ := call(t, cs, "beacon_call_operation", map[string]any{"operation": "stats.overview", "parameters": map[string]any{"iatas": "YOW,XXX"}})
	if env.Status != "not_found" || env.Reason != "UNKNOWN_AREA" {
		t.Fatalf("raw unknown area: %+v", env)
	}
	env, res := call(t, cs, "beacon_list_area_carriers", map[string]any{"from": "YOW", "to": "YUL"})
	if !res.IsError || env.Error == nil || env.Error.Reason != "AREA_POSITION_MISSING" {
		t.Fatalf("missing position: %+v", env)
	}
}

func TestSavedRouteCursorPreservesTiesAndFilters(t *testing.T) {
	f := newFakeReads()
	f.json("/iatas", `[{"iata":"YOW"},{"iata":"YUL"}]`)
	f.routes["/routes"] = func(r *http.Request) (int, string) {
		q := r.URL.Query()
		if q.Get("limit") != "2" {
			t.Errorf("lookahead: %v", q)
		}
		if q.Get("cursor") == "" {
			return 200, `[{"id":2,"lastSeen":1767225600000},{"id":1,"lastSeen":1767225600000}]`
		}
		if q.Get("cursor") != "1767225600000" || q.Get("cursorId") != "2" {
			t.Errorf("cursor lost timestamp tie: %v", q)
		}
		return 200, `[{"id":1,"lastSeen":1767225600000}]`
	}
	cs := connect(t, newTestServer(t, testConfig(t, nil), f).URL, "")
	env, _ := call(t, cs, "beacon_search_routes", map[string]any{"iata": "YOW", "limit": 1})
	if env.Page == nil || !env.Page.HasMore || env.Page.NextCursor == "" || count(env.Data) != 1 {
		t.Fatalf("first page: %+v", env)
	}
	cursor := env.Page.NextCursor
	env, _ = call(t, cs, "beacon_search_routes", map[string]any{"iata": "YOW", "limit": 1, "cursor": cursor})
	if env.Page == nil || env.Page.HasMore || count(env.Data) != 1 {
		t.Fatalf("last page: %+v", env)
	}
	env, res := call(t, cs, "beacon_search_routes", map[string]any{"iata": "YUL", "limit": 1, "cursor": cursor})
	if !res.IsError || env.Error == nil || env.Error.Code != codeInvalidArgument {
		t.Fatalf("changed filters: %+v", env)
	}
}

func TestDailySeriesDoesNotInventDistinctDailyObservers(t *testing.T) {
	raw := json.RawMessage(`{"since":1767225600000,"until":1767236400000,"hours":[{"hour":1767225600000,"status":"complete","values":{"observations":10,"uniquePackets":5,"activeObservers":2,"snrSamples":2,"snrSum":-10}},{"hour":1767229200000,"status":"complete","values":{"observations":20,"uniquePackets":6,"activeObservers":3,"snrSamples":3,"snrSum":-5}},{"hour":1767232800000,"status":"missing"}],"summary":{"observations":30,"uniquePackets":11,"activeObservers":3}}`)
	sh, err := shape(raw, true)
	if err != nil {
		t.Fatal(err)
	}
	env := &envelope{Data: sh.value}
	addSeriesCoverage(env)
	if err := compactStatsSeries(env, "24h", nil); err != nil {
		t.Fatal(err)
	}
	data := env.Data.(map[string]any)
	days := data["days"].([]any)
	day := days[0].(map[string]any)
	values := day["values"].(map[string]any)
	if len(days) != 1 || day["status"] != "partial" || day["missingHours"] != 1 || values["observations"] != float64(30) || values["observerHours"] != float64(5) || values["snrAvg"] != float64(-3) || values["activeObservers"] != nil {
		t.Fatalf("daily aggregation: %+v", day)
	}
	if data["hours"] != nil || data["summary"].(map[string]any)["activeObservers"] == nil {
		t.Fatalf("summary or compact series lost: %+v", data)
	}
}

func TestScopeSpellingAndObserverFacetsRemainExplicit(t *testing.T) {
	f := newFakeReads()
	f.json("/packets", `{"items":[],"hasMore":false}`)
	f.json("/scopes", `["#Europe","#europe","#eu"]`)
	f.routes["/observers"] = func(r *http.Request) (int, string) {
		if r.URL.Query().Get("type") != "" {
			return 200, `{"items":[],"hasMore":false}`
		}
		return 200, `{"items":[{"id":"` + nodeA + `","observerType":"future-client"}],"hasMore":true,"nextPageCursor":"more"}`
	}
	cs := connect(t, newTestServer(t, testConfig(t, nil), f).URL, "")
	env, _ := call(t, cs, "beacon_search_packets", map[string]any{"scope": "#EUROPE"})
	if env.Scope["didYouMean"] == nil || count(env.Data) != 0 {
		t.Fatalf("scope suggestion: %+v", env)
	}
	env, _ = call(t, cs, "beacon_search_packets", map[string]any{"scope": "#Europe"})
	if env.Scope["didYouMean"] != nil {
		t.Fatalf("exact scope must not be rewritten: %+v", env)
	}
	env, _ = call(t, cs, "beacon_search_observers", map[string]any{"type": "unknown", "includeTypeFacets": true})
	facets, ok := env.Scope["typeFacets"].(map[string]any)
	if !ok || facets["complete"] != false || facets["counts"].(map[string]any)["future-client"] != float64(1) {
		t.Fatalf("bounded type facets: %+v", env)
	}
}

func TestNoHubDoesNotAdvertiseSubscriptions(t *testing.T) {
	srv := newTestServer(t, testConfig(t, nil), newFakeReads())
	_, body := post(t, srv.URL, nil, `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"test","version":"1"}}}`)
	var result struct {
		Result struct {
			Capabilities struct {
				Resources *struct {
					Subscribe bool `json:"subscribe"`
				} `json:"resources"`
			} `json:"capabilities"`
		} `json:"result"`
	}
	if err := json.Unmarshal([]byte(body), &result); err != nil || result.Result.Capabilities.Resources == nil || result.Result.Capabilities.Resources.Subscribe {
		t.Fatalf("initialize advertises unavailable subscription support: %s (%v)", body, err)
	}
}

// The MCP facade must work against the original shared API, including its
// lack of an upper payload-breakdown bound and observation checkpoints.
func TestOverviewUsesOnlySupportedRESTWindow(t *testing.T) {
	f := newFakeReads()
	f.json("/iatas", `[{"iata":"JKG"}]`)
	f.json("/stats/overview", `{"since":1767225600000,"until":1767312000000,"windowHours":23,"totalPackets":4,"totalObservations":10}`)
	f.json("/stats/node-types", `[]`)
	f.routes["/stats/payload-breakdown"] = func(r *http.Request) (int, string) {
		q := r.URL.Query()
		if q.Get("iatas") != "JKG" || q.Get("since") != "1767225600000" || q.Has("until") {
			t.Errorf("unexpected payload breakdown query: %v", q)
		}
		return 200, `[{"payloadType":4,"count":8}]`
	}
	cs := connect(t, newTestServer(t, testConfig(t, nil), f).URL, "")
	for _, detail := range []string{"concise", "detailed"} {
		env, _ := call(t, cs, "beacon_get_network_overview", map[string]any{"iata": "JKG", "detail": detail})
		if env.Status != "ok" {
			t.Fatalf("overview: %+v", env)
		}
		quality := env.Data.(map[string]any)["quality"].(map[string]any)
		window := quality["payloadWindow"].(map[string]any)
		if quality["sharedSnapshot"] != false || quality["windowAlignment"] != "start_only" ||
			quality["payloadTotalMatchesOverview"] != false || quality["status"] != "partial" ||
			window["until"] != nil {
			t.Fatalf("incorrect window/coverage claims: %+v", quality)
		}
	}
}

func TestLegacyRegionErrorSanitizedOnlyAtMCPBoundary(t *testing.T) {
	rec := &boundedRecorder{header: http.Header{}, limit: 4096}
	rec.WriteHeader(http.StatusBadRequest)
	_, _ = rec.Write([]byte(`{"error":{"message":"region not found: no rows in result set"}}`))
	_, err := decodeRead(context.Background(), rec)
	ce, ok := err.(*callError)
	if !ok || ce.Code != codeNotFound || ce.Reason != "UNKNOWN_AREA" || strings.Contains(ce.Message, "no rows") {
		t.Fatalf("unsanitized error: %v", err)
	}
}

func TestOverviewNoCompleteHoursDoesNotClaimMissing(t *testing.T) {
	data := map[string]any{"overview": map[string]any{"windowHours": json.Number("0")}}
	addOverviewQuality(data)
	if data["quality"].(map[string]any)["status"] != "no_complete_hours" {
		t.Fatalf("quality: %+v", data["quality"])
	}
}

func TestDailyStatsRejectMalformedOrDuplicateHours(t *testing.T) {
	for _, raw := range []string{
		`{"hours":[{"hour":"invalid","status":"missing"}]}`,
		`{"hours":[{"hour":1767225600000,"status":"missing"},{"hour":1767225600000,"status":"missing"}]}`,
		`{"hours":[{"hour":1767225600000,"status":"invalid"}]}`,
	} {
		sh, err := shape(json.RawMessage(raw), true)
		if err != nil {
			t.Fatal(err)
		}
		if err := compactStatsSeries(&envelope{Data: sh.value}, "24h", nil); err == nil {
			t.Fatalf("accepted malformed series: %s", raw)
		}
	}
}
