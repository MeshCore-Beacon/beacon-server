// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/google/uuid"
	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/MeshCore-Beacon/beacon-server/internal/api"
)

func TestTelemetryCanBeNarrowedToOneSensorField(t *testing.T) {
	f := newFakeReads()
	f.json("/nodes/"+nodeA+"/telemetry", `{"range":"24h","points":[
		{"t":1767225600000,"readings":2,"batteryMv":4100,"sensors":[{"channel":1,"temperatureC":20.5},{"channel":2,"humidityPct":45.5,"temperatureC":18}]},
		{"t":1767229200000,"readings":1,"batteryMv":4090}]}`)
	srv := newTestServer(t, testConfig(t, nil), f)
	cs := connect(t, srv.URL, "")
	env, _ := call(t, cs, "beacon_get_node_history", map[string]any{"node": nodeA, "kind": "telemetry", "field": "humidityPct", "sensorChannel": 2})
	points := env.Data.(map[string]any)["telemetry"].(map[string]any)["points"].([]any)
	if len(points) != 1 {
		t.Fatalf("want the one point with humidity on channel 2, got %d", len(points))
	}
	p := points[0].(map[string]any)
	sensors := p["sensors"].([]any)
	if p["batteryMv"] != nil || len(sensors) != 1 || sensors[0].(map[string]any)["humidityPct"] != 45.5 || sensors[0].(map[string]any)["temperatureC"] != nil {
		t.Errorf("point %v", p)
	}
	env, _ = call(t, cs, "beacon_get_node_history", map[string]any{"node": nodeA, "kind": "telemetry", "field": "batteryMv"})
	if n := len(env.Data.(map[string]any)["telemetry"].(map[string]any)["points"].([]any)); n != 2 {
		t.Errorf("battery: want 2 points, got %d", n)
	}
	env, _ = call(t, cs, "beacon_get_node_history", map[string]any{"node": nodeA, "kind": "telemetry", "field": "pressureHpa"})
	if len(env.Data.(map[string]any)["telemetry"].(map[string]any)["points"].([]any)) != 0 || !strings.Contains(strings.Join(env.Notes, " "), "not reported") {
		t.Errorf("a field nobody reported: %v %v", env.Data, env.Notes)
	}
	// A field no reading can have is a mistake in the call, not a quiet sensor.
	before := f.count()
	for _, bad := range []string{"a.b", "battery", "channel", "sensors"} {
		if env, res := call(t, cs, "beacon_get_node_history", map[string]any{"node": nodeA, "kind": "telemetry", "field": bad}); !res.IsError || !strings.Contains(env.Error.Message, "batteryMv") {
			t.Errorf("field %q: %+v", bad, env)
		}
	}
	if f.count() != before {
		t.Error("an unknown field was read for")
	}
}

// A point stays only for a reading that was asked for and has a value.
func TestTelemetryPointsNeedARealMatch(t *testing.T) {
	f := newFakeReads()
	f.json("/nodes/"+nodeA+"/telemetry", `{"range":"24h","interval":"1h","polled":true,"foreign":"none","points":[
		{"t":1767225600000,"readings":2,"batteryMv":4100,"packetsSent":7,"counterSpanSecs":3600,"sensors":[{"channel":1,"temperatureC":20.5},{"channel":2,"humidityPct":45.5,"temperatureC":18}]},
		{"t":1767229200000,"readings":1,"batteryMv":4090},
		{"t":1767232800000,"readings":1,"temperatureC":31},
		{"t":1767236400000,"readings":1,"sensors":[{"channel":1,"temperatureC":19}]},
		{"t":1767240000000,"readings":1,"sensors":[{"channel":2,"temperatureC":null,"humidityPct":40}]},
		{"t":1767243600000,"readings":3,"sensors":[{"channel":2,"temperatureC":0}]},
		{"t":1767247200000,"readings":1,"sensors":[{"channel":2}]}]}`)
	srv := newTestServer(t, testConfig(t, nil), f)
	cs := connect(t, srv.URL, "")
	temperature := func(at string, readings, value float64) map[string]any {
		return map[string]any{"t": at, "readings": readings, "sensors": []any{map[string]any{"channel": 2.0, "temperatureC": value}}}
	}
	for _, detail := range []string{"concise", "detailed"} {
		ask := func(args map[string]any) (envelope, []any) {
			args["node"], args["kind"], args["detail"] = nodeA, "telemetry", detail
			env, res := call(t, cs, "beacon_get_node_history", args)
			if res.IsError {
				t.Fatalf("%v: %+v", args, env.Error)
			}
			points, ok := env.Data.(map[string]any)["telemetry"].(map[string]any)["points"].([]any)
			if !ok {
				t.Fatalf("%v: no list of points in %v", args, env.Data)
			}
			return env, points
		}
		for _, args := range []map[string]any{{"sensorChannel": 9}, {"sensorChannel": 9, "field": "batteryMv"}, {"sensorChannel": 2, "field": "batteryMv"}, {"field": "iaq"}} {
			env, points := ask(args)
			if len(points) != 0 || len(env.Notes) != 1 || !strings.Contains(env.Notes[0], "not reported") {
				t.Errorf("%s %v: points %v notes %v", detail, args, points, env.Notes)
			}
		}
		env, points := ask(map[string]any{"sensorChannel": 2, "field": "temperatureC"})
		want := []any{temperature("2026-01-01T00:00:00Z", 2, 18), temperature("2026-01-01T05:00:00Z", 3, 0)}
		if !reflect.DeepEqual(points, want) || len(env.Notes) != 0 {
			t.Errorf("%s: temperature on channel 2: %v %v", detail, points, env.Notes)
		}
		if _, points = ask(map[string]any{"sensorChannel": 2}); len(points) != 3 || points[0].(map[string]any)["batteryMv"] != nil || len(points[0].(map[string]any)["sensors"].([]any)) != 1 {
			t.Errorf("%s: channel 2: %v", detail, points)
		}
		if _, points = ask(map[string]any{"field": "temperatureC"}); len(points) != 4 || points[1].(map[string]any)["temperatureC"] != 31.0 {
			t.Errorf("%s: temperature anywhere: %v", detail, points)
		}
		// A counter means nothing without the time it was counted over.
		if _, points = ask(map[string]any{"field": "packetsSent"}); len(points) != 1 || points[0].(map[string]any)["counterSpanSecs"] != 3600.0 {
			t.Errorf("%s: a counter: %v", detail, points)
		}
		if _, points = ask(map[string]any{}); len(points) != 7 || points[0].(map[string]any)["batteryMv"] != 4100.0 {
			t.Errorf("%s: unfiltered: %v", detail, points)
		}
	}
}

// What a client is told an answer looks like must hold for every way a call can end.
func TestNodeHistoryKeepsItsSchema(t *testing.T) {
	f := newFakeReads()
	f.entities(match("node", nodeA, "SE-1", "partial_name"), match("node", nodeB, "SE-2", "partial_name"))
	f.json("/nodes/"+nodeA+"/activity", activityJSON)
	f.json("/nodes/"+nodeA+"/telemetry", `{"range":"24h","interval":"1h","polled":true,"foreign":"none","points":[{"t":1767225600123,"readings":1,"batteryMv":0,"sensors":[{"channel":1,"iaq":50,"iaqAccuracy":3}]}]}`)
	f.json("/nodes/"+nodeC+"/telemetry", `{"range":"24h","interval":"1h","polled":false,"foreign":"none","points":null}`)
	srv := newTestServer(t, testConfig(t, nil), f)
	cs := connect(t, srv.URL, "")
	list, err := cs.ListTools(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	at := slices.IndexFunc(list.Tools, func(tool *sdk.Tool) bool { return tool.Name == "beacon_get_node_history" })
	var schema jsonschema.Schema
	raw, _ := json.Marshal(list.Tools[at].OutputSchema)
	if err := json.Unmarshal(raw, &schema); err != nil {
		t.Fatal(err)
	}
	point := schema.Properties["data"].Properties["telemetry"].Properties["points"].Items
	if point.Properties["t"].Type != "string" || point.Properties["batteryMv"].Type != "integer" || slices.Contains(point.Required, "batteryMv") || point.Properties["sensors"].Items.Properties["humidityPct"].Type != "number" {
		t.Errorf("the schema of a point: %s", raw)
	}
	rules, err := schema.Resolve(nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		status string
		args   map[string]any
	}{
		{"ok", map[string]any{"kind": "activity", "node": nodeA, "detail": "detailed"}},
		{"ok", map[string]any{"kind": "telemetry", "node": nodeA}},
		{"ok", map[string]any{"kind": "telemetry", "node": nodeC}},
		{"ambiguous", map[string]any{"kind": "telemetry", "node": "SE-"}},
		{"not_found", map[string]any{"kind": "telemetry", "node": nodeB}},
		{"error", map[string]any{"kind": "telemetry", "node": nodeA, "interval": "5m"}},
	} {
		env, res := call(t, cs, "beacon_get_node_history", c.args)
		if env.Status != c.status || res.IsError != (c.status == "error") {
			t.Errorf("%v: %+v", c.args, env)
		}
		var answer any
		_ = json.Unmarshal([]byte(res.Content[0].(*sdk.TextContent).Text), &answer)
		if err := rules.Validate(answer); err != nil {
			t.Errorf("%v: %v", c.args, err)
		}
	}
	env, _ := call(t, cs, "beacon_get_node_history", map[string]any{"kind": "telemetry", "node": nodeA})
	if p := env.Data.(map[string]any)["telemetry"].(map[string]any)["points"].([]any)[0].(map[string]any); p["batteryMv"] != 0.0 || p["t"] != "2026-01-01T00:00:00.123Z" {
		t.Errorf("point %v", p)
	}
}

// Hours between the newest rollup and the raw rows are unknown, but only those inside the window matter.
func TestActivityReportsOnlyTheUnknownPartOfItsWindow(t *testing.T) {
	const from, to = int64(1767225600123), int64(1767312000123) // 2026-01-01T00:00:00.123Z, a day
	hour := func(h int64) string { return fmt.Sprint(from - 123 + h*hourMs) }
	f := newFakeReads()
	f.json("/nodes/"+nodeA, `{"id":"`+nodeA+`"}`)
	srv := newTestServer(t, testConfig(t, nil), f)
	cs := connect(t, srv.URL, "")
	for name, c := range map[string]struct {
		rolled, raw  string
		since, until any
	}{
		"before the window":   {hour(-5), hour(-2), nil, nil},
		"ends where it opens": {hour(-5), fmt.Sprint(from), nil, nil},
		"reaches into it":     {hour(-5), hour(3), "2026-01-01T00:00:00.123Z", "2026-01-01T03:00:00Z"},
		"inside it":           {hour(2), hour(4), "2026-01-01T02:00:00Z", "2026-01-01T04:00:00Z"},
		"all of it":           {hour(-5), hour(30), "2026-01-01T00:00:00.123Z", "2026-01-02T00:00:00.123Z"},
		"nothing rolled up":   {"null", hour(3), "2026-01-01T00:00:00.123Z", "2026-01-01T03:00:00Z"},
		"no overlap":          {hour(4), hour(4), nil, nil},
	} {
		f.json("/nodes/"+nodeA+"/activity", fmt.Sprintf(`{"windowStart":%d,"windowEnd":%d,"rolledUntil":%s,"rawFrom":%s,"range":"24h","summary":{"observations":0},"points":[]}`, from, to, c.rolled, c.raw))
		env, _ := call(t, cs, "beacon_get_node_history", map[string]any{"node": nodeA, "kind": "activity"})
		if env.Quality["unknownSince"] != c.since || env.Quality["unknownUntil"] != c.until || env.Scope["since"] != "2026-01-01T00:00:00.123Z" {
			t.Errorf("%s: quality %v scope %v", name, env.Quality, env.Scope)
		}
		// Silence can only be told where the whole window is known.
		env, _ = call(t, cs, "beacon_get_node", map[string]any{"node": nodeA})
		act := env.Data.(map[string]any)["activity"].(map[string]any)
		want := "no_samples"
		if c.since != nil {
			want = "unknown"
		}
		if act["status"] != want || act["unknownSince"] != c.since || act["unknownUntil"] != c.until {
			t.Errorf("%s: node activity %v", name, act)
		}
	}
}

func TestLatestTelemetryRanksBeforeTheLimit(t *testing.T) {
	f := newFakeReads()
	rows := []string{}
	for i := range 60 {
		mv := fmt.Sprintf(`,"batteryMv":%d`, 4000+i)
		switch i {
		case 50:
			mv = `,"batteryMv":3000`
		case 7, 8:
			mv = ""
		case 20, 21:
			mv = `,"batteryMv":3100`
		}
		// IDs run backwards, so equal values prove the order comes from the ID.
		rows = append(rows, fmt.Sprintf(`{"nodeId":"00000000-0000-4000-8000-0000000000%02d","nodeName":"n%d","sampledAt":1767225600000%s}`, 99-i, i, mv))
	}
	f.json("/nodes/telemetry/latest", `{"items":[`+strings.Join(rows, ",")+`]}`)
	srv := newTestServer(t, testConfig(t, nil), f)
	cs := connect(t, srv.URL, "")
	env, _ := call(t, cs, "beacon_list_latest_telemetry", map[string]any{"sort": "batteryMv", "limit": 1})
	got := env.Data.([]any)[0].(map[string]any)
	if got["nodeName"] != "n50" || got["sampledAt"] != "2026-01-01T00:00:00Z" {
		t.Errorf("lowest: %v", got)
	}
	if *env.Page.Total != 58 || *env.Page.Returned != 1 || !env.Page.Truncated || env.Quality["withoutValue"] != 2.0 {
		t.Errorf("page %+v quality %v", env.Page, env.Quality)
	}
	env, _ = call(t, cs, "beacon_list_latest_telemetry", map[string]any{"sort": "batteryMv", "limit": 3})
	if a, b := env.Data.([]any)[1].(map[string]any), env.Data.([]any)[2].(map[string]any); a["nodeName"] != "n21" || b["nodeName"] != "n20" {
		t.Errorf("tie: %v %v", a, b)
	}
	env, _ = call(t, cs, "beacon_list_latest_telemetry", map[string]any{"sort": "batteryMv", "order": "desc", "limit": 1})
	if got := env.Data.([]any)[0].(map[string]any); got["nodeName"] != "n59" {
		t.Errorf("highest: %v", got)
	}
	env, _ = call(t, cs, "beacon_list_latest_telemetry", nil)
	if *env.Page.Total != 60 || *env.Page.Returned != 20 {
		t.Errorf("unsorted page %+v", env.Page)
	}
}

func TestGetNodeTellsSilenceFromFailure(t *testing.T) {
	f := newFakeReads()
	f.json("/nodes/"+nodeA, `{"id":"`+nodeA+`","name":"Hill","lastSeen":1767225600000}`)
	f.json("/nodes/"+nodeA+"/activity", `{"windowStart":1767225600000,"windowEnd":1767312000000,"summary":{"observations":0},"points":[]}`)
	f.json("/nodes/"+nodeA+"/polling", `{"polled":true,"latestReadingAt":1767225900000,"standbys":[],"foreign":[]}`)
	f.json("/nodes/"+nodeA+"/telemetry", `{"polled":true,"points":[{"t":1767225600000,"readings":4,"batteryMv":4000}]}`)
	srv := newTestServer(t, testConfig(t, nil), f)
	cs := connect(t, srv.URL, "")
	env, _ := call(t, cs, "beacon_get_node", map[string]any{"node": nodeA})
	data := env.Data.(map[string]any)
	part := func(k string) map[string]any { return data[k].(map[string]any) }
	if part("activity")["status"] != "no_samples" || part("activity")["since"] != "2026-01-01T00:00:00Z" || part("polling")["status"] != "available" {
		t.Errorf("%v", data)
	}
	if tel := part("telemetry"); tel["status"] != "available" || tel["latestSampleAt"] != "2026-01-01T00:05:00Z" || tel["latestHourAverage"].(map[string]any)["t"] != "2026-01-01T00:00:00Z" {
		t.Errorf("telemetry %v", tel)
	}
	if data["node"].(map[string]any)["lastSeen"] != "2026-01-01T00:00:00Z" || !strings.Contains(env.Summary, "not whether it can be reached now") {
		t.Errorf("last heard: %v %s", data["node"], env.Summary)
	}
	// The read says which range it is over, not where that began: no bounds are made up for it.
	if tel := part("telemetry"); tel["range"] != "24h" || tel["since"] != nil || tel["until"] != nil {
		t.Errorf("telemetry bounds %v", tel)
	}
	if poller := part("poller"); poller["status"] != "unavailable" { // the read is missing here
		t.Errorf("poller %v", poller)
	}
	f.json("/nodes/"+nodeA+"/poller", `{"claim":null,"readings24h":0,"targets":[]}`)
	env, _ = call(t, cs, "beacon_get_node", map[string]any{"node": nodeA})
	if _, has := env.Data.(map[string]any)["poller"]; has {
		t.Error("a node that polls nothing has a poller part")
	}
	f.json("/nodes/"+nodeA+"/poller", `{"claim":null,"readings24h":3,"targets":[]}`)
	env, _ = call(t, cs, "beacon_get_node", map[string]any{"node": nodeA})
	if poller, _ := env.Data.(map[string]any)["poller"].(map[string]any); poller["status"] != "available" || poller["polls"].(map[string]any)["readings24h"] != 3.0 {
		t.Errorf("poller %v", poller)
	}
	f.fail("/nodes/"+nodeA+"/telemetry", 503, `{"error":{"code":"deadline_exceeded","message":"too slow"}}`)
	env, _ = call(t, cs, "beacon_get_node", map[string]any{"node": nodeA})
	if tel := env.Data.(map[string]any)["telemetry"].(map[string]any); tel["status"] != "unavailable" || tel["code"] != codeDeadlineExceeded {
		t.Errorf("failed part %v", tel)
	}
}

func TestNodeActivityHistory(t *testing.T) {
	f := newFakeReads()
	f.json("/nodes/"+nodeA+"/activity", activityJSON)
	srv := newTestServer(t, testConfig(t, nil), f)
	cs := connect(t, srv.URL, "")
	env, res := call(t, cs, "beacon_get_node_history", map[string]any{"node": nodeA, "kind": "activity", "range": "1h", "iata": nil})
	if q := f.last(t).URL.Query(); q.Get("exact") != "true" || q.Get("range") != "1h" {
		t.Errorf("query %v", q)
	}
	data := env.Data.(map[string]any)["activity"].(map[string]any)
	if data["observations"] != 19.0 || data["distinctPacketHashes"] != 1.0 || data["lastHeardAt"] != "2026-01-01T12:20:00Z" {
		t.Errorf("data %v", data)
	}
	if env.Scope["since"] != "2026-01-01T11:37:01Z" || env.Scope["until"] != "2026-01-01T12:37:01Z" {
		t.Errorf("scope %v", env.Scope)
	}
	if data["points"].([]any)[0].(map[string]any)["snrAvg"] != nil {
		t.Error("concise points carry signal")
	}
	var structured, text any
	raw, _ := json.Marshal(res.StructuredContent)
	_ = json.Unmarshal(raw, &structured)
	_ = json.Unmarshal([]byte(res.Content[0].(*sdk.TextContent).Text), &text)
	if !reflect.DeepEqual(structured, text) {
		t.Error("the text is not the structured answer")
	}
	// The raw rows before the window are gone.
	f.json("/nodes/"+nodeA+"/activity", `{"windowStart":1767268800000,"windowEnd":1767271021000,"requestedStart":1767267421000,"summary":{"observations":2},"points":[]}`)
	env, _ = call(t, cs, "beacon_get_node_history", map[string]any{"node": nodeA, "kind": "activity", "detail": "detailed"})
	if env.Scope["requestedSince"] != "2026-01-01T11:37:01Z" || env.Scope["since"] != "2026-01-01T12:00:00Z" || env.Data.(map[string]any)["activity"].(map[string]any)["distinctPacketHashes"] != nil || len(env.Notes) != 1 {
		t.Errorf("pruned: %+v", env)
	}
}

// The beginning of the window can be lost without a gap inside it. Silence after that says nothing about before.
func TestALostBeginningIsNotSilence(t *testing.T) {
	f := newFakeReads()
	f.json("/nodes/"+nodeA, `{"id":"`+nodeA+`"}`)
	srv := newTestServer(t, testConfig(t, nil), f)
	cs := connect(t, srv.URL, "")
	for heard, status := range map[int]string{0: "unknown", 3: "available"} {
		f.json("/nodes/"+nodeA+"/activity", fmt.Sprintf(`{"requestedStart":1767225660000,"windowStart":1767229200000,"windowEnd":1767312060000,"summary":{"observations":%d},"points":[]}`, heard))
		env, _ := call(t, cs, "beacon_get_node", map[string]any{"node": nodeA})
		act := env.Data.(map[string]any)["activity"].(map[string]any)
		if act["status"] != status || act["coverage"] != "partial" || act["requestedSince"] != "2026-01-01T00:01:00Z" || act["since"] != "2026-01-01T01:00:00Z" {
			t.Errorf("%d heard: %v", heard, act)
		}
		env, _ = call(t, cs, "beacon_get_node_history", map[string]any{"node": nodeA, "kind": "activity"})
		if env.Quality["coverage"] != "partial" || env.Scope["requestedSince"] != "2026-01-01T00:01:00Z" || !strings.Contains(strings.Join(env.Notes, " "), "unknown, not zero") {
			t.Errorf("%d heard: %v %v", heard, env.Quality, env.Notes)
		}
	}
}

// Readings that were left out are not readings nobody took.
func TestExcludedReadingsAreExplained(t *testing.T) {
	f := newFakeReads()
	f.json("/nodes/"+nodeA, `{"id":"`+nodeA+`"}`)
	f.json("/nodes/"+nodeA+"/telemetry", `{"range":"24h","polled":true,"untrustedReadings":4,"points":[]}`)
	srv := newTestServer(t, testConfig(t, nil), f)
	cs := connect(t, srv.URL, "")
	env, _ := call(t, cs, "beacon_get_node", map[string]any{"node": nodeA})
	if tel := env.Data.(map[string]any)["telemetry"].(map[string]any); tel["status"] != "excluded" || tel["untrustedReadings"] != 4.0 || tel["hoursWithReadings"] != 0.0 {
		t.Errorf("%v", tel)
	}
	if f.last(t).URL.Query().Has("include") || !strings.Contains(strings.Join(env.Notes, " "), "includeUntrusted") {
		t.Errorf("read %s, notes %v", f.last(t).URL, env.Notes)
	}
	env, _ = call(t, cs, "beacon_get_node_history", map[string]any{"node": nodeA, "kind": "telemetry", "field": "batteryMv"})
	if len(env.Notes) != 1 || !strings.Contains(env.Notes[0], "includeUntrusted") || f.last(t).URL.Query().Has("include") {
		t.Errorf("read %s, notes %v", f.last(t).URL, env.Notes)
	}
}

func TestAFailedPartSaysWhenToRetry(t *testing.T) {
	f := newFakeReads()
	f.json("/nodes/"+nodeA, `{"id":"`+nodeA+`"}`)
	for _, part := range []string{"/activity", "/polling", "/poller", "/telemetry"} {
		f.fail("/nodes/"+nodeA+part, 503, `{"error":{"code":"unavailable","message":"busy"}}`)
	}
	srv := newTestServer(t, testConfig(t, nil), f)
	env, _ := call(t, connect(t, srv.URL, ""), "beacon_get_node", map[string]any{"node": nodeA})
	for _, name := range []string{"activity", "polling", "poller", "telemetry"} {
		if p := env.Data.(map[string]any)[name].(map[string]any); p["status"] != "unavailable" || p["retryAfterSeconds"] != 30.0 {
			t.Errorf("%s: %v", name, p)
		}
	}
}

func TestRankedReadings(t *testing.T) {
	a, b, c := uuid.UUID{1}, uuid.UUID{2}, uuid.UUID{3}
	r := api.NodeLatestReadings{Items: []api.NodeLatestReading{
		{NodeID: c, BatteryMV: new(int32(3000))}, {NodeID: a, SampledAt: 9}, {NodeID: b, BatteryMV: new(int32(3000))}, {NodeID: a, BatteryMV: new(int32(4000))},
	}}
	ids := func(rows []api.NodeLatestReading) (out []uuid.UUID) {
		for _, r := range rows {
			out = append(out, r.NodeID)
		}
		return out
	}
	if got := ids(rankReadings(r, "batteryMv", false)); !reflect.DeepEqual(got, []uuid.UUID{b, c, a}) {
		t.Errorf("ascending %v", got)
	}
	if got := ids(rankReadings(r, "batteryMv", true)); !reflect.DeepEqual(got, []uuid.UUID{a, b, c}) {
		t.Errorf("descending %v", got)
	}
	if got := rankReadings(r, "sampledAt", false); len(got) != 4 {
		t.Errorf("by time %v", got)
	}
}
