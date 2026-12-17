// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"context"
	"net/http"
	"testing"
)

func TestTraceContext(t *testing.T) {
	const valid = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	for _, tc := range []struct {
		name   string
		values []string
		want   string
	}{
		{"valid", []string{valid}, "4bf92f3577b34da6a3ce929d0e0e4736"},
		{"missing", nil, ""},
		{"duplicate", []string{valid, valid}, ""},
		{"invalid", []string{"not-a-trace"}, ""},
		{"zero trace", []string{"00-00000000000000000000000000000000-00f067aa0ba902b7-01"}, ""},
		{"zero span", []string{"00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01"}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := withTraceContext(context.Background(), http.Header{"Traceparent": tc.values})
			if got := traceFrom(ctx).id(); got != tc.want {
				t.Fatalf("trace id = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestRoutingHeaderAnnotations(t *testing.T) {
	for _, tool := range allTools() {
		for name, property := range tool.schema.Properties {
			_, annotated := property.Extra["x-mcp-header"]
			want := property.Type == "string" && (name == "iata" || name == "region" || name == "operation")
			if annotated != want {
				t.Fatalf("%s.%s: header annotation = %v, want %v", tool.name, name, annotated, want)
			}
		}
	}
}
