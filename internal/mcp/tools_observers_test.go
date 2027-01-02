// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/MeshCore-Beacon/beacon-server/internal/api"
)

func TestObserverTelemetryStatistics(t *testing.T) {
	f := newFakeReads()
	points := []string{}
	for i := range 250 {
		mv := 4000
		if i == 2 {
			mv = 3000 // outside the 200 points listed
		}
		points = append(points, fmt.Sprintf(`{"t":%d,"batteryMv":%d}`, 1767225600000+int64(i)*60000, mv))
	}
	f.json("/observers/"+nodeA+"/telemetry", `{"range":"24h","interval":"1h","points":[`+strings.Join(points, ",")+`]}`)
	srv := newTestServer(t, testConfig(t, nil), f)
	cs := connect(t, srv.URL, "")
	env, _ := call(t, cs, "beacon_get_observer_history", map[string]any{"kind": "telemetry", "observer": nodeA})
	data := env.Data.(map[string]any)["telemetry"].(map[string]any)
	battery := data["statistics"].(map[string]any)["batteryMv"].(map[string]any)
	want := map[string]any{"sampleCount": 250.0, "min": 3000.0, "max": 4000.0, "latest": 4000.0, "latestAt": "2026-01-01T04:09:00Z"}
	if data["sampling"] != "raw" || data["interval"] != nil || !reflect.DeepEqual(battery, want) || len(data["points"].([]any)) != 200 || *env.Page.Total != 250 {
		t.Errorf("sampling %v battery %v page %+v", data["sampling"], battery, env.Page)
	}
	env, _ = call(t, cs, "beacon_get_observer_history", map[string]any{"kind": "telemetry", "observer": nodeA, "interval": "6h"})
	if data := env.Data.(map[string]any)["telemetry"].(map[string]any); data["sampling"] != "bucketed" || data["interval"] != "6h" {
		t.Errorf("bucketed: %v %v", data["sampling"], data["interval"])
	}
}

func TestGetObserverJudgesItsHealth(t *testing.T) {
	f := newFakeReads()
	f.entities(match("observer", nodeA, "Hill", "exact_name", "GOT"))
	f.json("/observers/"+nodeA, `{"id":"`+nodeA+`","displayName":"Hill","status":"online","lastStatusAt":1767225600000,"lastSeen":1767225600000,"radioSf":8}`)
	point := func(h, n int64) string {
		return fmt.Sprintf(`{"t":%d,"observations":%d}`, 1767225600000+h*hourMs, n)
	}
	f.json("/observers/"+nodeA+"/activity", fmt.Sprintf(`{"windowStart":1767225600000,"windowEnd":%d,"summary":{"latestRecordedAt":1767243600000},"points":[%s]}`,
		1767225600000+5*hourMs+1000, strings.Join([]string{point(0, 5), point(2, 0), point(4, 1)}, ",")))
	f.json("/observers/"+nodeA+"/telemetry", `{"points":[]}`)
	srv := newTestServer(t, testConfig(t, nil), f)
	before := f.count()
	env, res := call(t, connect(t, srv.URL, ""), "beacon_get_observer", map[string]any{"observer": "hill", "region": "east-coast"})
	if res.IsError || f.count()-before > callMaxReads {
		t.Fatalf("%+v after %d reads", env.Error, f.count()-before)
	}
	data := env.Data.(map[string]any)
	act := data["activity"].(map[string]any)
	if act["status"] != "available" || act["gapCount"] != 1.0 {
		t.Errorf("activity %v", act)
	}
	if !reflect.DeepEqual(act["gaps"], []any{map[string]any{"since": "2026-01-01T01:00:00Z", "until": "2026-01-01T04:00:00Z", "hours": 3.0}}) {
		t.Errorf("gaps %v", act["gaps"])
	}
	if data["observer"].(map[string]any)["radioSf"] != 8.0 || data["observer"].(map[string]any)["status"] != "online" {
		t.Errorf("observer %v", data["observer"])
	}
	for k, want := range map[string]string{"latestPacket": "available", "telemetry": "no_samples"} {
		if got := data[k].(map[string]any)["status"]; got != want {
			t.Errorf("%s: %v, want %s", k, got, want)
		}
	}
}

func TestObserversByTraffic(t *testing.T) {
	f := newFakeReads()
	f.json("/observers/directory", `{"items":[{"id":"`+nodeA+`","displayName":"Hill","observationCount":9}],"hasMore":true,"nextCursor":44,"windowStart":1767225600000,"windowEnd":1767229200000}`)
	srv := newTestServer(t, testConfig(t, nil), f)
	cs := connect(t, srv.URL, "")
	env, _ := call(t, cs, "beacon_search_observers", map[string]any{"traffic": true, "sort": "name", "since": "7d"})
	if env.Page == nil || !env.Page.HasMore || env.Page.NextCursor == "" || env.Scope["windowStart"] != "2026-01-01T00:00:00Z" || len(env.Data.([]any)) != 1 {
		t.Errorf("directory: page %+v scope %v", env.Page, env.Scope)
	}
	// The next page reuses the exact window of the first, whatever the caller's relative since says now.
	call(t, cs, "beacon_search_observers", map[string]any{"traffic": true, "sort": "name", "since": "7d", "cursor": env.Page.NextCursor})
	if q := f.last(t).URL.Query(); q.Get("cursor") != "44" || q.Get("since") != "1767225600000" || q.Get("until") != "1767229200000" || q.Get("sort") != "name" {
		t.Errorf("directory second page: %v", q)
	}
	if _, res := call(t, cs, "beacon_search_observers", map[string]any{"traffic": true, "cursor": "Y3Vyc29yPTQ0"}); !res.IsError { // cursor=44
		t.Error("a plain cursor without its window was accepted")
	}
}

// An observer nothing is known about is not one that heard nothing.
func TestObserverActivityNamesItsUnknownHours(t *testing.T) {
	f := newFakeReads()
	f.json("/observers/"+nodeA, `{"id":"`+nodeA+`"}`)
	f.json("/observers/"+nodeA+"/telemetry", `{"points":[]}`)
	f.json("/observers/"+nodeA+"/activity", `{"windowStart":1767225600000,"windowEnd":1767232800000,"rolledUntil":1767218400000,"rawFrom":1767229200000,"points":[]}`)
	srv := newTestServer(t, testConfig(t, nil), f)
	cs := connect(t, srv.URL, "")
	env, _ := call(t, cs, "beacon_get_observer_history", map[string]any{"observer": nodeA, "kind": "activity"})
	if env.Quality["unknownSince"] != "2026-01-01T00:00:00Z" || env.Quality["unknownUntil"] != "2026-01-01T01:00:00Z" || len(env.Notes) != 1 {
		t.Errorf("history: %v %v", env.Quality, env.Notes)
	}
	env, _ = call(t, cs, "beacon_get_observer", map[string]any{"observer": nodeA})
	data := env.Data.(map[string]any)
	if act := data["activity"].(map[string]any); act["status"] != "unknown" || act["unknownHours"] != 1.0 {
		t.Errorf("activity: %v", act)
	}
	if tel := data["telemetry"].(map[string]any); tel["range"] != "24h" || tel["since"] != nil {
		t.Errorf("telemetry: %v", tel)
	}
}

func TestObserverStatistics(t *testing.T) {
	tel := api.ObserverTelemetry{Points: []api.ObserverTelemetryPoint{
		{T: 30, BatteryMV: new(int32(4000))}, {T: 10, BatteryMV: new(int32(3000))}, {T: 20, BatteryMV: new(int32(4100)), UptimeSeconds: new(int64(0))},
	}}
	got := telemetryStats(tel)
	if want := (fieldStat{SampleCount: 3, Min: 3000, Max: 4100, Latest: 4000, LatestAt: 30}); *got["batteryMv"] != want {
		t.Errorf("battery %+v", *got["batteryMv"])
	}
	if got["uptimeSeconds"] == nil || got["noiseFloorDb"] != nil {
		t.Errorf("fields %v", got)
	}
}

func TestObserverGaps(t *testing.T) {
	hour := time.Hour.Milliseconds()
	heard := func(h, n int64) api.ObserverActivityPoint {
		return api.ObserverActivityPoint{T: h * hour, Observations: n}
	}
	gaps, unknown := hearingGaps(api.ObserverActivity{WindowEnd: 7*hour + 1, Points: []api.ObserverActivityPoint{heard(0, 5), heard(2, 0), heard(4, 1)}})
	want := []gap{{1 * hour, 4 * hour, 3}, {5 * hour, 7 * hour, 2}}
	if !reflect.DeepEqual(gaps, want) || unknown != 0 {
		t.Errorf("gaps %v unknown %d", gaps, unknown)
	}
	// Hours the server holds no records for are unknown, not silent, and split a gap in two.
	gaps, unknown = hearingGaps(api.ObserverActivity{WindowEnd: 4 * hour, RolledUntil: new(1 * hour), RawFrom: new(3 * hour)})
	if len(gaps) != 2 || unknown != 2 {
		t.Errorf("gaps %v unknown %d", gaps, unknown)
	}
}
