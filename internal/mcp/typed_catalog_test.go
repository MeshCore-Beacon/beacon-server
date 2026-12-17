// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"slices"
	"strings"
	"testing"
)

// Guard the public catalogue while changing the internal handler types.
// Every property below was already part of the tool contract before migration.
func TestTypedCataloguePreservesArgumentNames(t *testing.T) {
	expected := map[string]string{
		"beacon_analyze_crossings":       "hours map sideA sideB",
		"beacon_call_operation":          "operation parameters",
		"beacon_compare_areas":           "areaA areaB detail",
		"beacon_compare_nodes":           "nodeA nodeB onAmbiguous range",
		"beacon_compare_observers":       "detail iata observerA observerB onAmbiguous region since until",
		"beacon_diagnose_node":           "iata node onAmbiguous range region",
		"beacon_find_entity":             "iata kind query region",
		"beacon_get_network_breakdown":   "by detail iata includeEmpty includeHourly limit region since sort summaryOnly",
		"beacon_get_network_overview":    "detail iata region",
		"beacon_get_node":                "detail iata neighborLimit node onAmbiguous region",
		"beacon_get_node_activity":       "detail iata node onAmbiguous range region",
		"beacon_get_node_telemetry":      "detail iata includeUntrusted interval metric node onAmbiguous range region sensorChannel",
		"beacon_get_observer":            "detail iata observer onAmbiguous region",
		"beacon_get_observer_activity":   "detail iata interval observer onAmbiguous range region until",
		"beacon_get_observer_telemetry":  "detail iata interval observer onAmbiguous range region",
		"beacon_get_packet":              "detail hash observationLimit",
		"beacon_get_polling_status":      "detail iata node onAmbiguous region",
		"beacon_get_rankings":            "detail iata limit metric region since",
		"beacon_get_reception_stats":     "detail iata kind region since until",
		"beacon_get_route_evidence":      "cursor detail iata limit pathKey range since until",
		"beacon_get_server_info":         "detail",
		"beacon_get_stats_series":        "detail iata includeSeries interval region since until",
		"beacon_get_trace":               "detail tag",
		"beacon_list_area_carriers":      "from hours limit to",
		"beacon_list_areas":              "country detail search",
		"beacon_list_brokers":            "kind limit",
		"beacon_list_channels":           "cursor decryptable detail hash iata limit",
		"beacon_list_latest_telemetry":   "detail iata limit region",
		"beacon_list_node_packets":       "cursor detail iata limit node onAmbiguous region",
		"beacon_list_observer_adverts":   "cursor detail iata limit observer onAmbiguous region",
		"beacon_list_observer_directory": "broker cursor detail iata limit name region scope since sort status type until",
		"beacon_list_operations":         "group operation",
		"beacon_list_scopes":             "detail iata limit name region",
		"beacon_repeater_reach":          "detail hours iata map maxHops node onAmbiguous region",
		"beacon_search_messages":         "afterId channelHash channelId cursor detail iata limit region scope since",
		"beacon_search_nodes":            "areaMatch cursor detail fields heardSince iata limit name order poller region scope sort summaryOnly type",
		"beacon_search_observers":        "broker cursor detail fields iata includeTypeFacets limit name region scope status summaryOnly type",
		"beacon_search_packets":          "afterObservationId cursor detail hashPrefix iata limit payloadType region routeType scope since summaryOnly until",
		"beacon_search_routes":           "crossArea cursor detail direction from hopCount iata limit to",
		"beacon_search_traces":           "detail iata limit region scope since type until",
	}
	tools := allTools()
	if len(tools) != len(expected) {
		t.Fatalf("got %d tools, want %d", len(tools), len(expected))
	}
	for _, tool := range tools {
		if tool.err != nil || tool.schema == nil || tool.register == nil {
			t.Fatalf("%s is not a valid typed tool: %v", tool.name, tool.err)
		}
		want, ok := expected[tool.name]
		if !ok {
			t.Fatalf("unexpected tool %s", tool.name)
		}
		fields := make([]string, 0, len(tool.schema.Properties))
		for name := range tool.schema.Properties {
			fields = append(fields, name)
		}
		slices.Sort(fields)
		if got := strings.Join(fields, " "); got != want {
			t.Errorf("%s input fields: got %q, want %q", tool.name, got, want)
		}
		delete(expected, tool.name)
	}
	if len(expected) != 0 {
		t.Fatalf("missing tools: %v", expected)
	}
}
