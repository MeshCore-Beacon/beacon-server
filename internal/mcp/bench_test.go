// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"testing"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

// benchCall measures one tool call through the middleware and the SDK, over an in-memory connection.
func benchCall(b *testing.B, f *fakeReads, name string, args map[string]any, refused bool) {
	was := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(io.Discard, nil)))
	defer slog.SetDefault(was)
	f.forget = true
	cs := connectInMemory(b, f)
	var size int
	b.ReportAllocs()
	for b.Loop() {
		res, err := cs.CallTool(context.Background(), &sdk.CallToolParams{Name: name, Arguments: args})
		if err != nil || res.IsError != refused {
			b.Fatal(err, res)
		}
		size = len(res.Content[0].(*sdk.TextContent).Text)
	}
	b.ReportMetric(float64(size), "reply-bytes")
}

func BenchmarkSmallReply(b *testing.B) {
	f := newFakeReads()
	f.json("/nodes/"+nodeA+"/activity", activityJSON)
	benchCall(b, f, "beacon_get_node_history", map[string]any{"kind": "activity", "node": nodeA}, false)
}

func BenchmarkNearLimitReply(b *testing.B) {
	f := newFakeReads()
	f.json("/stats/series", seriesJSON(1767225600000, 300, 300))
	benchCall(b, f, "beacon_get_network_stats", map[string]any{"kind": "series", "since": "2026-01-01", "until": "2026-01-14"}, false)
}

// BenchmarkOversizedReply is what finding out that a month of hours does not fit costs.
func BenchmarkOversizedReply(b *testing.B) {
	f := newFakeReads()
	f.json("/stats/series", seriesJSON(1767225600000, 720, 720))
	benchCall(b, f, "beacon_get_network_stats", map[string]any{"kind": "series", "since": "2026-01-01", "until": "2026-01-31"}, true)
}

// BenchmarkFilteredTelemetry cuts the longest history there is, hourly for 30 days, down to one sensor field.
func BenchmarkFilteredTelemetry(b *testing.B) {
	point := `{"t":1767225600000,"readings":4,"batteryMv":4100,"temperatureC":20.5,"uptimeSeconds":90000,"packetsSent":7,"counterSpanSecs":3600,"sensors":[%s]}`
	sensors := make([]string, 4)
	for i := range sensors {
		sensors[i] = fmt.Sprintf(`{"channel":%d,"temperatureC":20.5,"humidityPct":45.5,"pressureHpa":1013.2}`, i+1)
	}
	f := newFakeReads()
	f.json("/nodes/"+nodeA+"/telemetry", `{"range":"720h","points":[`+strings.TrimSuffix(strings.Repeat(fmt.Sprintf(point, strings.Join(sensors, ","))+",", 720), ",")+`]}`)
	benchCall(b, f, "beacon_get_node_history", map[string]any{"kind": "telemetry", "node": nodeA, "field": "humidityPct", "sensorChannel": 2}, false)
}

func BenchmarkNormalize(b *testing.B) {
	schema := inputSchema[searchPacketsInput]()
	b.ReportAllocs()
	for b.Loop() {
		normalize(map[string]json.RawMessage{"iata": json.RawMessage(`"YOW"`), "payloadType": json.RawMessage(`"advert"`), "since": json.RawMessage(`"24h"`),
			"until": json.RawMessage(`"2026-01-01T00:00:00Z"`), "limit": json.RawMessage(`"7"`), "afterObservationId": json.RawMessage(`9007199254740993`)}, schema)
	}
}

// BenchmarkTooLargeFallback is what every successful call pays for having its oversized answer's error at hand.
func BenchmarkTooLargeFallback(b *testing.B) {
	in := nodeHistoryInput{Kind: "activity", Detail: "detailed"}
	series := &envelope{inParts: &parts{span: span{1767225600000, 1767225600000 + 720*hourMs}}}
	for name, env := range map[string]*envelope{"advice": {}, "parts": series} {
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				_ = errTooLarge(in, env)
			}
		})
	}
}
