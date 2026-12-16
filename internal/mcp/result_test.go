// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestShapeNestedObjects(t *testing.T) {
	raw := json.RawMessage(`{"items":[{"name":"Hill\nTop","value":null,"metadata":{"extra":1},"child":{"lastSeen":1767225600000}}],"nextPageCursor":"ab\tcd"}`)
	for _, tt := range []struct {
		detailed bool
		want     string
	}{
		{false, `{"items":[{"child":{"lastSeen":"2026-01-01T00:00:00Z"},"name":"Hill Top"}],"nextPageCursor":"ab\tcd"}`},
		{true, `{"items":[{"child":{"lastSeen":1767225600000},"metadata":{"extra":1},"name":"Hill Top","value":null}],"nextPageCursor":"ab\tcd"}`},
	} {
		got, err := shape(raw, tt.detailed)
		if err != nil {
			t.Fatal(err)
		}
		data, err := json.Marshal(got.value)
		if err != nil {
			t.Fatal(err)
		}
		if !got.userText || string(data) != tt.want {
			t.Errorf("detailed=%t, user text=%t, result=%s", tt.detailed, got.userText, data)
		}
	}
}

func BenchmarkShapeNodePage(b *testing.B) {
	const item = `{"name":"Hill","lastSeen":1767225600000,"value":null,"metadata":{"data":1},"child":{"count":42}}`
	raw := json.RawMessage(`{"items":[` + strings.Repeat(item+",", 99) + item + `],"hasMore":true}`)
	b.ReportAllocs()
	for b.Loop() {
		if _, err := shape(raw, false); err != nil {
			b.Fatal(err)
		}
	}
}
