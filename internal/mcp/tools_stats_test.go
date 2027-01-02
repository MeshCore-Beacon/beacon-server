// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"encoding/json"
	"fmt"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/MeshCore-Beacon/beacon-server/internal/api"
)

func TestOverviewPartsCoverTheSameHours(t *testing.T) {
	f := newFakeReads()
	since := int64(1767225600000)
	f.json("/stats/node-types", `[]`)
	f.json("/stats/overview", overviewJSON(since, 9, 1, since+3*hourMs))
	f.json("/stats/payload-breakdown", `[{"payloadType":4,"payloadTypeName":"advert","count":9}]`)
	srv := newTestServer(t, testConfig(t, nil), f)
	cs := connect(t, srv.URL, "")
	env, _ := call(t, cs, "beacon_get_network_overview", map[string]any{"iata": "GOT"})
	if q := f.last(t).URL.Query(); q.Get("since") != fmt.Sprint(since) || q.Get("until") != fmt.Sprint(since+24*hourMs) || q.Get("iatas") != "GOT" {
		t.Errorf("payload query %v", q)
	}
	if env.Scope["since"] != "2026-01-01T00:00:00Z" || env.Scope["until"] != "2026-01-02T00:00:00Z" {
		t.Errorf("scope %v", env.Scope)
	}
	want := map[string]any{"expectedHours": 24.0, "completeHours": 23.0, "missingHours": []any{"2026-01-01T03:00:00Z"}, "revision": 1.0, "packetCounting": "distinct_per_hour", "coverage": "partial",
		"payloadTypes": map[string]any{"observations": 9.0, "totalObservations": 9.0, "matchesTotal": true, "hoursCovered": "not_reported"}}
	if !reflect.DeepEqual(env.Quality, want) {
		t.Errorf("quality %v", env.Quality)
	}
	if !strings.Contains(env.Summary, "23 of 24 hours") {
		t.Errorf("summary %s", env.Summary)
	}
	// The window moves on between the reads: both parts are read again, once.
	reads := 0
	f.routes["/stats/overview"] = func(*http.Request) (int, string) {
		reads++
		if reads == 1 {
			return 200, overviewJSON(since, 9, 1)
		}
		return 200, overviewJSON(since+hourMs, 12, 2)
	}
	f.routes["/stats/payload-breakdown"] = func(r *http.Request) (int, string) {
		if r.URL.Query().Get("since") == fmt.Sprint(since) {
			return 200, `[{"payloadType":4,"count":3}]`
		}
		return 200, `[{"payloadType":4,"count":12}]`
	}
	env, _ = call(t, cs, "beacon_get_network_overview", map[string]any{"region": "east-coast"})
	if reads != 2 || env.Scope["since"] != "2026-01-01T01:00:00Z" || len(env.Notes) != 0 {
		t.Errorf("reads %d scope %v notes %v", reads, env.Scope, env.Notes)
	}
	// A difference that stays is told, without reading on.
	f.json("/stats/overview", overviewJSON(since, 100, 1))
	before := f.count()
	env, _ = call(t, cs, "beacon_get_network_overview", nil)
	if split := env.Quality["payloadTypes"].(map[string]any); split["matchesTotal"] != false || split["observations"] != 3.0 || split["totalObservations"] != 100.0 {
		t.Errorf("discrepancy %v", split)
	}
	if len(env.Notes) != 1 || f.count()-before != 4 {
		t.Errorf("notes %v, %d reads", env.Notes, f.count()-before)
	}
	// The split on its own is read for the overview's hours.
	f.json("/stats/overview", overviewJSON(since, 3, 1))
	env, _ = call(t, cs, "beacon_get_network_stats", map[string]any{"kind": "payload_types"})
	if q := f.last(t).URL.Query(); q.Get("since") != fmt.Sprint(since) || q.Get("until") != fmt.Sprint(since+24*hourMs) || env.Quality["completeHours"] != 24.0 {
		t.Errorf("breakdown %v %v", q, env.Quality)
	}
}

func TestEachNetworkStatisticHasItsRead(t *testing.T) {
	f := newFakeReads()
	for kind, path := range map[string]string{"signal": "/stats/signal", "paths": "/stats/paths", "scopes": "/stats/scopes",
		"hourly_observations": "/stats/observations", "node_types": "/stats/node-types", "radio_presets": "/stats/radio-presets"} {
		body := `[]`
		if kind == "signal" || kind == "paths" {
			body = `{"since":1767225600000,"until":1767229200000}`
		}
		f.json(path, body)
		srv := newTestServer(t, testConfig(t, nil), f)
		env, _ := call(t, connect(t, srv.URL, ""), "beacon_get_network_stats", map[string]any{"kind": kind})
		if env.Status != "ok" || env.Scope["kind"] != kind || f.last(t).URL.Path != "/api/v1"+path {
			t.Errorf("%s: %q from %s", kind, env.Status, f.last(t).URL.Path)
		}
		if windowed := kind != "node_types" && kind != "radio_presets"; f.last(t).URL.Query().Has("since") != windowed {
			t.Errorf("%s: query %v", kind, f.last(t).URL.Query())
		}
	}
}

// The split is checked as a whole, before limit cuts it, and a total nobody has is not zero.
func TestPayloadSplitIsCheckedAgainstTheTotal(t *testing.T) {
	const since = int64(1767225600000)
	f := newFakeReads()
	f.json("/stats/node-types", `[]`)
	f.json("/stats/payload-breakdown", `[{"payloadType":4,"count":9},{"payloadType":5,"count":3}]`)
	srv := newTestServer(t, testConfig(t, nil), f)
	cs := connect(t, srv.URL, "")
	split := func(args map[string]any) (envelope, map[string]any) {
		args["kind"] = "payload_types"
		env, _ := call(t, cs, "beacon_get_network_stats", args)
		q, _ := env.Quality["payloadTypes"].(map[string]any)
		return env, q
	}
	f.json("/stats/overview", overviewJSON(since, 12, 1))
	if env, q := split(map[string]any{"limit": 1}); q["matchesTotal"] != true || q["observations"] != 12.0 || len(env.Data.([]any)) != 1 || len(env.Notes) != 0 {
		t.Errorf("cut: %v %v", q, env.Notes)
	}
	f.json("/stats/overview", overviewJSON(since, 20, 1))
	if env, q := split(map[string]any{}); q["matchesTotal"] != false || q["totalObservations"] != 20.0 || len(env.Notes) != 1 {
		t.Errorf("discrepancy: %v %v", q, env.Notes)
	}
	f.json("/stats/series", `{"since":1767225600000,"until":1767229200000,"completeHours":1,"hours":[{"hour":1767225600000,"status":"complete"}],"summary":{"observations":11}}`)
	if _, q := split(map[string]any{"since": "2026-01-01T00:00:00Z", "until": "2026-01-01T01:00:00Z"}); q["matchesTotal"] != false || q["totalObservations"] != 11.0 {
		t.Errorf("over a window: %v", q)
	}
	all := make([]int64, 24)
	for i := range all {
		all[i] = since + int64(i)*hourMs
	}
	f.json("/stats/overview", overviewJSON(since, 0, 1, all...))
	env, q := split(map[string]any{})
	if _, has := q["totalObservations"]; has || q["matchesTotal"] != nil {
		t.Errorf("no complete hour: %v", q)
	}
	env, _ = call(t, cs, "beacon_get_network_overview", nil)
	if o := env.Data.(map[string]any)["overview"].(map[string]any); o["totalObservations"] != nil || o["totalPackets"] != nil || !strings.Contains(env.Summary, "unknown, not zero") {
		t.Errorf("no complete hour: %v, %s", o, env.Summary)
	}
	f.json("/stats/overview", overviewJSON(since, 0, 1))
	f.json("/stats/payload-breakdown", `[]`)
	env, _ = call(t, cs, "beacon_get_network_overview", nil)
	if o := env.Data.(map[string]any)["overview"].(map[string]any); o["totalObservations"] != 0.0 {
		t.Errorf("a known zero: %v", o)
	}
}

// The server prepares rankings by their limit: asking for another number of rows would miss the prepared one.
func TestARankingAsksForExactlyItsLimit(t *testing.T) {
	f := newFakeReads()
	f.json("/stats/top-observers", `[{"observationCount":2},{"observationCount":1}]`)
	srv := newTestServer(t, testConfig(t, nil), f)
	cs := connect(t, srv.URL, "")
	for limit, full := range map[int]bool{2: true, 20: false} {
		env, _ := call(t, cs, "beacon_get_rankings", map[string]any{"metric": "observers", "limit": limit})
		if f.last(t).URL.Query().Get("limit") != fmt.Sprint(limit) || strings.Contains(env.Summary, "may be more") != full {
			t.Errorf("limit %d: %s, %s", limit, f.last(t).URL, env.Summary)
		}
	}
}

// Asked from 12:05 to 12:45 the server rounds both ends down to 12:00. Nothing was counted, which is not zero.
func TestAWindowWithoutAWholeHour(t *testing.T) {
	const noon = int64(1767268800000) // 2026-01-01T12:00:00Z
	f := newFakeReads()
	empty := fmt.Sprintf(`{"since":%d,"until":%d,"receptions":0,"earliestComplete":%d,"completeHours":0,"hours":[],"summary":{"observations":0}}`, noon, noon, noon-90*24*hourMs)
	for _, kind := range []string{"series", "signal", "paths"} {
		f.json("/stats/"+kind, empty)
	}
	srv := newTestServer(t, testConfig(t, nil), f)
	cs := connect(t, srv.URL, "")
	for _, kind := range []string{"series", "payload_types", "signal", "paths"} {
		before := f.count()
		env, res := call(t, cs, "beacon_get_network_stats", map[string]any{"kind": kind, "since": "2026-01-01T12:05:00Z", "until": "2026-01-01T12:45:00Z"})
		if env.Status != "ok" || env.Quality["coverage"] != "none" || env.Quality["reason"] != "empty_interval" || f.count() != before+1 {
			t.Errorf("%s: %+v, %d reads", kind, env.Quality, f.count()-before)
		}
		text := res.Content[0].(*sdk.TextContent).Text
		for _, claim := range []string{"are complete", `"observations":0`, `"receptions":0`, "0 payload type"} {
			if strings.Contains(text, claim) {
				t.Errorf("%s: claims %q: %s", kind, claim, text)
			}
		}
		if q := f.last(t).URL.Query(); q.Get("since") != fmt.Sprint(noon+5*60000) || q.Get("until") != fmt.Sprint(noon+45*60000) {
			t.Errorf("%s: read %v", kind, q)
		}
		// What it suggests is a call that holds the time asked about.
		try, _ := env.Quality["tryInstead"].(map[string]any)
		if try["since"] != "2026-01-01T12:00:00Z" || try["until"] != "2026-01-01T13:00:00Z" {
			t.Errorf("%s: try %v", kind, try)
		}
	}
	// The hour now running has no statistics yet, so widening to it would not help.
	now := time.Now().UnixMilli() / hourMs * hourMs
	f.json("/stats/series", fmt.Sprintf(`{"since":%d,"until":%d,"hours":[]}`, now, now))
	env, _ := call(t, cs, "beacon_get_network_stats", map[string]any{"kind": "series", "since": isoTime(now), "until": isoTime(now + 1)})
	if try, _ := env.Quality["tryInstead"].(map[string]any); try["until"] != isoTime(now) || try["since"] != isoTime(now-24*hourMs) {
		t.Errorf("the running hour: %v", env.Quality)
	}
	// Equal ends can also mean that the whole window is older than what is kept.
	f.json("/stats/series", empty)
	env, _ = call(t, cs, "beacon_get_network_stats", map[string]any{"kind": "series", "since": "2025-01-01", "until": "2025-01-05"})
	if try, _ := env.Quality["tryInstead"].(map[string]any); env.Quality["reason"] != "before_retention" || try["since"] != isoTime(noon-90*24*hourMs) {
		t.Errorf("too old: %v", env.Quality)
	}
}

// No hours, some hours and every hour are three different answers, and only the last can be a quiet network.
func TestSeriesCoverage(t *testing.T) {
	const since = int64(1767225600000)
	f := newFakeReads()
	f.json("/stats/payload-breakdown", `[]`)
	srv := newTestServer(t, testConfig(t, nil), f)
	cs := connect(t, srv.URL, "")
	quiet := fmt.Sprintf(`{"since":%d,"until":%d,"earliestComplete":%d,"completeHours":1,"hours":[{"hour":%d,"status":"complete","values":{"observations":0}}],"summary":{"observations":0}}`, since, since+hourMs, since, since)
	for _, c := range []struct {
		name, body, coverage string
		reason, total        any
	}{
		{"none", seriesJSON(since, 4, 0), "none", "no_complete_hours", nil},
		{"some", seriesJSON(since, 4, 3), "partial", nil, 3 * 48211.0},
		{"all", seriesJSON(since, 4, 4), "complete", nil, 4 * 48211.0},
		{"all, quiet", quiet, "complete", nil, 0.0},
	} {
		f.json("/stats/series", c.body)
		args := map[string]any{"kind": "series", "since": "2026-01-01T00:00:00Z", "until": "2026-01-01T04:00:00Z"}
		env, _ := call(t, cs, "beacon_get_network_stats", args)
		data := env.Data.(map[string]any)
		sum, _ := data["summary"].(map[string]any)
		if env.Quality["coverage"] != c.coverage || env.Quality["reason"] != c.reason || sum["observations"] != c.total || len(data["hours"].([]any)) == 0 {
			t.Errorf("%s: %v %v", c.name, env.Quality, sum)
		}
		args["kind"] = "payload_types"
		env, _ = call(t, cs, "beacon_get_network_stats", args)
		split, _ := env.Quality["payloadTypes"].(map[string]any)
		if env.Quality["coverage"] != c.coverage || split["totalObservations"] != c.total || c.total == nil && (split["observations"] != nil || env.Data != nil) {
			t.Errorf("%s: split %v %v", c.name, env.Quality, env.Data)
		}
	}
}

// A long series does not fit in one answer. The error names windows that do. Read with the other arguments as they
// were, they hold every hour once and end where the first call did, also when that is no whole number of windows.
func TestAnOversizedSeriesCanBeReadInParts(t *testing.T) {
	const first = int64(1767225600000)
	f := newFakeReads()
	f.routes["/stats/series"] = func(r *http.Request) (int, string) {
		since, until := int64(atoi(t, r.URL.Query().Get("since"))), int64(atoi(t, r.URL.Query().Get("until")))
		since = max(since, first) // the oldest hour kept
		hours := int((until - since) / hourMs)
		return 200, seriesJSON(since, hours, hours)
	}
	srv := newTestServer(t, testConfig(t, nil), f)
	cs := connect(t, srv.URL, "")
	for _, c := range []struct {
		name          string
		askedFrom     int64
		hours, calls  int
		area, detail  string
		beforeTheKept bool
	}{
		{"30 days", first, 30 * 24, 3, "", "concise", false},
		{"25 days", first, 25 * 24, 3, "GOT", "detailed", false},
		{"25 days and 7 hours", first, 25*24 + 7, 3, "GOT", "concise", false},
		{"clipped", first - 24*hourMs, 25 * 24, 3, "GOT", "concise", true},
	} {
		end := first + int64(c.hours)*hourMs
		args := map[string]any{"kind": "series", "detail": c.detail, "since": isoTime(c.askedFrom), "until": isoTime(end)}
		if c.area != "" {
			args["iata"] = c.area
		}
		env, res := call(t, cs, "beacon_get_network_stats", args)
		if !res.IsError || env.Error.Code != codeTooLarge || !strings.Contains(env.Error.Message, isoTime(end)) || !strings.Contains(env.Error.Message, "cannot be added") {
			t.Fatalf("%s: %+v", c.name, env.Error)
		}
		// The parts start where the kept hours do, so only this error can say that some are gone.
		lost := env.Error.Quality
		if (lost != nil) != c.beforeTheKept || c.beforeTheKept && (lost["reason"] != "clipped_by_retention" || lost["unknownSince"] != isoTime(c.askedFrom) || lost["unknownUntil"] != isoTime(first) || !strings.Contains(env.Error.Message, "not kept")) {
			t.Errorf("%s: lost hours: %v, %s", c.name, lost, env.Error.Message)
		}
		part := env.Error.TryInstead
		seen, calls := map[int64]bool{}, 0
		for since, until := part["since"], part["until"]; ; {
			args["since"], args["until"] = since, until
			if env, res = call(t, cs, "beacon_get_network_stats", args); res.IsError {
				t.Fatalf("%s: %v: %+v", c.name, args, env.Error)
			}
			calls++
			if q := f.last(t).URL.Query(); q.Get("iatas") != c.area || env.Scope["kind"] != "series" || env.Quality["coverage"] != "complete" {
				t.Errorf("%s: read %v, scope %v, quality %v", c.name, q, env.Scope, env.Quality["coverage"])
			}
			for _, h := range env.Data.(map[string]any)["hours"].([]any) {
				var hour int64
				switch v := h.(map[string]any)["hour"].(type) {
				case string:
					hour, _ = parseWhen("hour", v, time.Now())
				case float64: // detailed
					hour = int64(v)
				}
				if seen[hour] || hour < first || hour >= end {
					t.Errorf("%s: hour %s came twice or is outside the window", c.name, isoTime(hour))
				}
				seen[hour] = true
			}
			from, _ := parseWhen("since", since, time.Now())
			to, _ := parseWhen("until", until, time.Now())
			if to >= end {
				break
			}
			since, until = until, isoTime(min(to+to-from, end))
		}
		if len(seen) != c.hours || calls != c.calls {
			t.Errorf("%s: %d different hours in %d calls", c.name, len(seen), calls)
		}
	}
}

// The longest window an oversized answer suggests has to fit, whatever the counts.
func TestASuggestedWindowAlwaysFits(t *testing.T) {
	big := api.StatsSeriesValues{Observations: 1e10, UniquePackets: 1e10, ActiveObservers: 1e6, ActiveIATAs: 1e5, ScopedPackets: 1e10, ActiveScopes: 1e6,
		MaxPathEntries: 255, SNRSum: -123456789012.25, SNRSamples: 1e10, RSSISum: -1e12, RSSISamples: 1e10}
	row, _ := json.Marshal(api.StatsSeriesHour{Hour: 1767225600000, Status: "complete", Values: &big})
	if size := partHours * (len(row) + len(`"2026-01-01T00:00:00Z"`)); size > resultMaxBytes-4<<10 {
		t.Errorf("%d hours can take %d bytes", partHours, size)
	}
}

// The server keeps hours for so long and cuts a window to those. What it then counted can be complete and quiet; the
// hours it cut off are neither.
func TestAClippedWindowIsNotCompleteCoverage(t *testing.T) {
	const kept = int64(1767225600000) // 2026-01-01
	f := newFakeReads()
	f.json("/stats/payload-breakdown", `[]`)
	srv := newTestServer(t, testConfig(t, nil), f)
	cs := connect(t, srv.URL, "")
	quiet := func(hours, missing int) string {
		out := api.StatsSeries{Since: kept, Until: kept + int64(hours)*hourMs, CompleteHours: hours - missing, EarliestComplete: new(kept)}
		for i := range hours {
			h := api.StatsSeriesHour{Hour: kept + int64(i)*hourMs, Status: "complete", Values: &api.StatsSeriesValues{}}
			if i < missing {
				h.Status, h.Values = "missing", nil
			}
			out.Hours = append(out.Hours, h)
		}
		body, _ := json.Marshal(out)
		return string(body)
	}
	for _, c := range []struct {
		name, body, since, until, coverage string
		reason, unknownUntil               any
		complete, expected                 float64
	}{
		{"clipped", quiet(24, 0), "2025-12-31", "2026-01-02", "partial", "clipped_by_retention", "2026-01-01T00:00:00Z", 24, 24},
		{"clipped, asked off the hour", quiet(24, 0), "2025-12-31T00:20:00Z", "2026-01-02T00:40:00Z", "partial", "clipped_by_retention", "2026-01-01T00:00:00Z", 24, 24},
		{"clipped, with a gap", quiet(24, 2), "2025-12-31", "2026-01-02", "partial", "clipped_by_retention", "2026-01-01T00:00:00Z", 22, 24},
		{"clipped, nothing finished", quiet(24, 24), "2025-12-31", "2026-01-02", "none", "no_complete_hours", "2026-01-01T00:00:00Z", 0, 24},
		{"only rounded", quiet(24, 0), "2026-01-01T00:20:00Z", "2026-01-02T00:40:00Z", "complete", nil, nil, 24, 24},
		{"only a gap", quiet(24, 2), "2026-01-01", "2026-01-02", "partial", nil, nil, 22, 24},
		{"quiet", quiet(24, 0), "2026-01-01", "2026-01-02", "complete", nil, nil, 24, 24},
	} {
		f.json("/stats/series", c.body)
		for kind, reads := range map[string]int{"series": 1, "payload_types": 2} {
			before := f.count()
			env, _ := call(t, cs, "beacon_get_network_stats", map[string]any{"kind": kind, "since": c.since, "until": c.until})
			q := env.Quality
			if q["coverage"] != c.coverage || q["reason"] != c.reason || q["unknownUntil"] != c.unknownUntil || q["completeHours"] != c.complete || q["expectedHours"] != c.expected || f.count() != before+reads {
				t.Errorf("%s, %s: %v, %d reads", c.name, kind, q, f.count()-before)
			}
			clipped := c.unknownUntil != nil
			if clipped && q["unknownSince"] != "2025-12-31T00:00:00Z" || strings.Contains(env.Summary, "not kept") != clipped {
				t.Errorf("%s, %s: %v %s", c.name, kind, q["unknownSince"], env.Summary)
			}
			if env.Scope["since"] != "2026-01-01T00:00:00Z" || env.Scope["until"] != "2026-01-02T00:00:00Z" || clipped && env.Scope["requestedSince"] == nil {
				t.Errorf("%s, %s: scope %v", c.name, kind, env.Scope)
			}
			if kind == "series" && c.complete > 0 {
				if sum := env.Data.(map[string]any)["summary"].(map[string]any); sum["observations"] != 0.0 {
					t.Errorf("%s: a counted zero is gone: %v", c.name, sum)
				}
			}
		}
	}
	// Nothing at all is left of a window that ended before the kept hours.
	f.json("/stats/series", fmt.Sprintf(`{"since":%d,"until":%d,"earliestComplete":%d,"hours":[]}`, kept-96*hourMs, kept-96*hourMs, kept))
	for _, kind := range []string{"series", "payload_types"} {
		env, _ := call(t, cs, "beacon_get_network_stats", map[string]any{"kind": kind, "since": "2025-12-20", "until": "2025-12-28"})
		if env.Quality["coverage"] != "none" || env.Quality["reason"] != "before_retention" || strings.Contains(env.Summary, "whole hour") || !strings.Contains(strings.Join(env.Notes, " "), "another period") {
			t.Errorf("expired, %s: %v %s %v", kind, env.Quality, env.Summary, env.Notes)
		}
	}
}

// The reception reads leave out hours without saying why, so what is not there can only be told as not there.
func TestReceptionHoursWithoutARowAreUnexplained(t *testing.T) {
	const since = int64(1767225600000)
	f := newFakeReads()
	srv := newTestServer(t, testConfig(t, nil), f)
	cs := connect(t, srv.URL, "")
	rows := map[string]string{
		"signal": `{"hour":%d,"receptions":4,"snrSamples":4,"snrAverage":0,"rssiSamples":4,"rssiAverage":-97.5}`,
		"paths":  `{"hour":%d,"receptions":4,"oneByte":0,"twoByte":0,"threeByte":0,"empty":4,"trace":0,"unclassified":0,"maxEntries":0}`,
	}
	for kind, row := range rows {
		for _, c := range []struct {
			hours, rows int
			without     []any
		}{
			{1, 0, []any{"2026-01-01T00:00:00Z"}},
			{2, 1, []any{"2026-01-01T01:00:00Z"}},
			{2, 2, []any{}},
		} {
			hourly := []string{}
			for i := range c.rows {
				hourly = append(hourly, fmt.Sprintf(row, since+int64(i)*hourMs))
			}
			until := since + int64(c.hours)*hourMs
			f.json("/stats/"+kind, fmt.Sprintf(`{"since":%d,"until":%d,"receptions":%d,"hourly":[%s]}`, since, until, 4*c.rows, strings.Join(hourly, ",")))
			before := f.count()
			env, _ := call(t, cs, "beacon_get_network_stats", map[string]any{"kind": kind, "since": isoTime(since), "until": isoTime(until)})
			q, data := env.Quality, env.Data.(map[string]any)
			if q["coverage"] != "unknown" || q["expectedHours"] != float64(c.hours) || q["returnedHours"] != float64(c.rows) || !reflect.DeepEqual(q["hoursWithoutRows"], c.without) || f.count() != before+1 {
				t.Errorf("%s %d/%d: %v, %d reads", kind, c.rows, c.hours, q, f.count()-before)
			}
			if data["receptions"] != float64(4*c.rows) || len(data["hourly"].([]any)) != c.rows {
				t.Errorf("%s %d/%d: %v", kind, c.rows, c.hours, data)
			}
			if c.rows > 0 && kind == "signal" {
				if h := data["hourly"].([]any)[0].(map[string]any); h["snrAverage"] != 0.0 || h["rssiAverage"] != -97.5 {
					t.Errorf("a real zero is gone: %v", h)
				}
			}
			if told := strings.Contains(strings.Join(env.Notes, " "), "does not say why"); told != (c.rows < c.hours) {
				t.Errorf("%s %d/%d: %v", kind, c.rows, c.hours, env.Notes)
			}
		}
	}
}
