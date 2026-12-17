// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"context"
	"net/http"
	"regexp"
	"strings"
)

// Preserve W3C version-00 trace context for correlation. No tracing exporter
// or remote sampling decisions are configured by this package.
type traceContext struct {
	parent string
}

type traceContextKey struct{}

var traceParentPattern = regexp.MustCompile(`^00-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}$`)

func withTraceContext(ctx context.Context, headers http.Header) context.Context {
	values := headers.Values("Traceparent")
	if len(values) != 1 {
		return ctx
	}
	parent := values[0]
	if !traceParentPattern.MatchString(parent) {
		return ctx
	}
	if parent[3:35] == strings.Repeat("0", 32) || parent[36:52] == strings.Repeat("0", 16) {
		return ctx
	}
	return context.WithValue(ctx, traceContextKey{}, traceContext{parent: parent})
}

func traceFrom(ctx context.Context) traceContext {
	trace, _ := ctx.Value(traceContextKey{}).(traceContext)
	return trace
}

func (t traceContext) id() string {
	if t.parent == "" {
		return ""
	}
	return t.parent[3:35]
}
