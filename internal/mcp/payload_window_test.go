// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"encoding/json"
	"net/url"
	"testing"
)

func TestPinPayloadStart(t *testing.T) {
	for _, tc := range []struct {
		name    string
		data    map[string]any
		wantErr bool
	}{
		{"ISO", map[string]any{"since": "2026-01-01T00:00:00Z", "until": "2026-01-02T00:00:00Z"}, false},
		{"epoch", map[string]any{"since": json.Number("1767225600000"), "until": json.Number("1767312000000")}, false},
		{"missing end", map[string]any{"since": "2026-01-01T00:00:00Z"}, true},
		{"non-hour", map[string]any{"since": "2026-01-01T00:01:00Z", "until": "2026-01-02T00:00:00Z"}, true},
		{"reversed", map[string]any{"since": "2026-01-02T00:00:00Z", "until": "2026-01-01T00:00:00Z"}, true},
		{"fractional", map[string]any{"since": "2026-01-01T00:00:00.000001Z", "until": "2026-01-02T00:00:00Z"}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := url.Values{"iatas": {"JKG"}}
			err := pinPayloadStart(q, tc.data)
			if tc.wantErr {
				if err == nil || q.Has("since") || q.Has("until") {
					t.Fatalf("invalid window accepted or query modified: %v (%v)", q, err)
				}
				return
			}
			if err != nil || q.Get("since") != "1767225600000" || q.Has("until") || q.Get("iatas") != "JKG" {
				t.Fatalf("query %v: %v", q, err)
			}
		})
	}
}
