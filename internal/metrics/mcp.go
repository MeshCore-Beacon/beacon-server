// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package metrics

import "github.com/prometheus/client_golang/prometheus"

var (
	// MCPToolCalls counts MCP tool calls. The tool label is the fixed tool name, never caller input.
	MCPToolCalls = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "beacon_mcp_tool_calls_total",
		Help: "MCP tool calls, by tool and outcome.",
	}, []string{"tool", "outcome"})

	// MCPToolDuration is how long each MCP tool call took.
	MCPToolDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "beacon_mcp_tool_seconds",
		Help:    "MCP tool call duration, by tool.",
		Buckets: httpBuckets,
	}, []string{"tool"})

	// MCPReads counts the REST reads MCP made in-process.
	MCPReads = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "beacon_mcp_reads_total",
		Help: "In-process REST reads made for MCP, by status class.",
	}, []string{"status"})

	// MCPRejected counts requests turned away before they reached a handler.
	MCPRejected = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "beacon_mcp_rejected_total",
		Help: "MCP requests rejected, by reason (origin, key, rate, streams).",
	}, []string{"reason"})

	// MCPStreams is how many change streams are open.
	MCPStreams = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "beacon_mcp_streams",
		Help: "Open MCP subscription streams.",
	})
)

func init() {
	Registry.MustRegister(MCPToolCalls, MCPToolDuration, MCPReads, MCPRejected, MCPStreams)
}
