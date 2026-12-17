// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"

	"github.com/google/jsonschema-go/jsonschema"
)

// Each tool's success data model. The server advertises only the minimal
// envelope, so these are checked against real tool output in tests: the
// shared call helper applies checkOutput to every result.

type entityOutput struct {
	ID   string  `json:"id"`
	Name *string `json:"name,omitempty"`
}

type nodeOutput struct {
	ID              string  `json:"id"`
	Name            *string `json:"name,omitempty"`
	LastSeen        string  `json:"lastSeen,omitempty"`
	LastHeardInArea *string `json:"lastHeardInArea,omitempty"`
	LocationMatch   string  `json:"locationMatch,omitempty"`
}

type observerOutput struct {
	ID           string `json:"id"`
	ObserverType string `json:"observerType,omitempty"`
}

type packetOutput struct {
	PacketHash       string `json:"packetHash"`
	ObservationCount *int64 `json:"observationCount,omitempty"`
}

type messageOutput struct {
	ID      int64   `json:"id"`
	Content *string `json:"content,omitempty"`
}

type areaOutput struct {
	IATA string `json:"iata"`
}

type regionOutput struct {
	ID    int64    `json:"id"`
	Slug  string   `json:"slug"`
	IATAs []string `json:"iatas"`
}

type areaListOutput struct {
	IATAs   []areaOutput   `json:"iatas"`
	Regions []regionOutput `json:"regions"`
}

type countOutput struct {
	Count int64 `json:"count"`
}

type overviewMetricsOutput struct {
	Since             string `json:"since"`
	Until             string `json:"until"`
	TotalPackets      int64  `json:"totalPackets"`
	TotalObservations int64  `json:"totalObservations"`
	WindowHours       int    `json:"windowHours"`
}

type overviewQualityOutput struct {
	Status          string `json:"status"`
	PacketCountType string `json:"packetCountType"`
}

type overviewOutput struct {
	Overview     overviewMetricsOutput `json:"overview"`
	NodeTypes    []countOutput         `json:"nodeTypes"`
	PayloadTypes []countOutput         `json:"payloadTypes"`
	Quality      overviewQualityOutput `json:"quality"`
}

type seriesCountsOutput struct {
	Observations  int64 `json:"observations"`
	UniquePackets int64 `json:"uniquePackets"`
}

type seriesCoverageOutput struct {
	Status        string `json:"status"`
	CompleteHours int    `json:"completeHours"`
	PartialHours  int    `json:"partialHours"`
	MissingHours  int    `json:"missingHours"`
}

type seriesOutput struct {
	Since    string               `json:"since"`
	Until    string               `json:"until"`
	Coverage seriesCoverageOutput `json:"coverage"`
	Summary  seriesCountsOutput   `json:"summary"`
}

type activityOutput struct {
	Summary map[string]any   `json:"summary"`
	Points  []map[string]any `json:"points"`
}

type telemetryOutput struct {
	Range  string           `json:"range"`
	Points []map[string]any `json:"points"`
}

type pollingOutput struct {
	PolledBy map[string]any `json:"polledBy"`
	Polls    map[string]any `json:"polls"`
}

type traceOutput struct {
	TraceTag string           `json:"traceTag"`
	Packets  []map[string]any `json:"packets"`
}

// Continuation is reported in page, not in data.
type routeEvidenceOutput struct {
	Route map[string]any   `json:"route"`
	Items []map[string]any `json:"items"`
}

type carriersOutput struct {
	Packets  int64            `json:"packets"`
	Carriers []map[string]any `json:"carriers"`
}

type crossingsOutput struct {
	CrossingPackets int64            `json:"crossingPackets"`
	Repeaters       []map[string]any `json:"repeaters"`
}

type reachOutput struct {
	Packets    int64            `json:"packets"`
	Areas      []map[string]any `json:"areas"`
	Directions []map[string]any `json:"directions"`
}

type observerComparisonOutput struct {
	Both         int64 `json:"both"`
	OnlyA        int64 `json:"onlyA"`
	OnlyB        int64 `json:"onlyB"`
	TotalPackets int64 `json:"totalPackets"`
}

// Infer stable field types and required properties using the same library as
// the MCP SDK. These are open, partial REST projections, not new REST DTOs.
func resultModel[T any]() *jsonschema.Schema {
	schema, err := jsonschema.For[T](nil)
	if err != nil {
		panic(fmt.Errorf("MCP output model: %w", err))
	}
	openResultModel(schema)
	return schema
}

func openResultModel(s *jsonschema.Schema) {
	if s == nil {
		return
	}
	if s.Properties != nil {
		s.AdditionalProperties = nil
		for _, name := range []string{"id", "packetHash", "traceTag", "iata", "slug"} {
			if p := s.Properties[name]; p != nil && p.Type == "string" {
				p.MinLength = ptr(1)
			}
		}
	}
	if len(s.Types) == 2 && slices.Contains(s.Types, "null") && slices.Contains(s.Types, "array") {
		s.Type, s.Types = "array", nil
	}
	for _, property := range s.Properties {
		openResultModel(property)
	}
	openResultModel(s.Items)
}

func nonemptyText() map[string]any {
	return map[string]any{"type": "string", "minLength": 1}
}

func objectResult() map[string]any {
	return map[string]any{"type": "object", "minProperties": 1}
}

func arrayResult(item any) map[string]any {
	return map[string]any{"type": "array", "items": item}
}

func eitherResult(variants ...any) map[string]any {
	return map[string]any{"anyOf": variants}
}

func requireObjectFields(names ...string) map[string]any {
	p := map[string]any{}
	for _, name := range names {
		p[name] = objectResult()
	}
	return map[string]any{"type": "object", "required": names, "properties": p}
}

// Each of the 40 tools has a success data shape. Only tools whose public
// operation is deliberately polymorphic use a union. The REST read boundary
// additionally validates variant-specific identities/counts before shaping.
func resultDataSchema(name string) any {
	rows := arrayResult(objectResult())
	switch name {
	case "beacon_get_server_info":
		return resultModel[serverInfoOutput]()
	case "beacon_list_areas":
		return resultModel[areaListOutput]()
	case "beacon_find_entity":
		list := arrayResult(resultModel[entityOutput]())
		return map[string]any{"type": "object", "minProperties": 1,
			"properties": map[string]any{"nodes": list, "observers": list},
			"anyOf":      []any{map[string]any{"required": []string{"nodes"}}, map[string]any{"required": []string{"observers"}}}}
	case "beacon_get_node":
		return resultModel[nodeOutput]()
	case "beacon_search_nodes":
		return arrayResult(resultModel[nodeOutput]())
	case "beacon_get_observer":
		return resultModel[observerOutput]()
	case "beacon_search_observers", "beacon_list_observer_directory":
		return arrayResult(resultModel[observerOutput]())
	case "beacon_get_packet":
		return resultModel[packetOutput]()
	case "beacon_search_packets":
		return arrayResult(resultModel[packetOutput]())
	case "beacon_search_messages":
		return arrayResult(resultModel[messageOutput]())
	case "beacon_get_network_overview":
		return resultModel[overviewOutput]()
	case "beacon_get_stats_series":
		return resultModel[seriesOutput]()
	case "beacon_get_node_activity":
		return resultModel[activityOutput]()
	case "beacon_get_node_telemetry", "beacon_get_observer_telemetry", "beacon_get_observer_activity":
		return resultModel[telemetryOutput]()
	case "beacon_get_polling_status":
		return resultModel[pollingOutput]()
	case "beacon_get_trace":
		return resultModel[traceOutput]()
	case "beacon_get_route_evidence":
		return resultModel[routeEvidenceOutput]()
	case "beacon_list_area_carriers":
		return resultModel[carriersOutput]()
	case "beacon_analyze_crossings":
		return resultModel[crossingsOutput]()
	case "beacon_repeater_reach":
		return resultModel[reachOutput]()
	case "beacon_compare_observers":
		return resultModel[observerComparisonOutput]()
	case "beacon_compare_nodes":
		return requireObjectFields("nodeA", "nodeB")
	case "beacon_compare_areas":
		return requireObjectFields("areaA", "areaB")
	case "beacon_diagnose_node":
		return requireObjectFields("node")
	case "beacon_get_reception_stats":
		return map[string]any{"type": "object", "required": []string{"since", "until", "receptions"},
			"properties": map[string]any{"since": nonemptyText(), "until": nonemptyText(), "receptions": map[string]any{"type": "integer", "minimum": 0}}}
	case "beacon_get_rankings", "beacon_get_network_breakdown", "beacon_list_node_packets",
		"beacon_list_latest_telemetry", "beacon_list_observer_adverts", "beacon_list_brokers",
		"beacon_list_channels", "beacon_search_traces":
		return rows
	case "beacon_search_routes":
		directional := map[string]any{"type": "object", "properties": map[string]any{"out": rows, "in": rows},
			"anyOf": []any{map[string]any{"required": []string{"out"}}, map[string]any{"required": []string{"in"}}}}
		return eitherResult(rows, directional)
	case "beacon_list_scopes":
		return eitherResult(arrayResult(nonemptyText()), map[string]any{"type": "object", "required": []string{"name"},
			"properties": map[string]any{"name": nonemptyText()}})
	case "beacon_list_operations":
		return eitherResult(arrayResult(resultModel[operationListEntry]()), resultModel[Operation]())
	case "beacon_call_operation":
		// The selected operation determines the shape, enforced by the read
		// contract before this deliberately polymorphic result is built.
		return eitherResult(objectResult(), map[string]any{"type": "array"})
	}
	panic(fmt.Sprintf("missing MCP output contract for %s", name))
}

// outputSchema is a tool's private output contract: the envelope fields and
// the tool's success data model. Cross-field status rules are in
// checkResultContract.
func outputSchema(name string) map[string]any {
	properties := map[string]any{
		"status":     map[string]any{"enum": []string{"ok", "not_found", "ambiguous", "error"}},
		"summary":    nonemptyText(),
		"reason":     nonemptyText(),
		"data":       resultDataSchema(name),
		"scope":      map[string]any{"type": "object"},
		"page":       resultModel[pageInfo](),
		"links":      map[string]any{"type": "object"},
		"notes":      arrayResult(map[string]any{"type": "string"}),
		"error":      map[string]any{"type": "object", "required": []string{"code", "message"}, "properties": map[string]any{"code": map[string]any{"enum": resultErrorCodes}, "message": nonemptyText()}},
		"candidates": map[string]any{"type": "array", "minItems": 1, "items": objectResult()},
	}
	if allowsSummaryOnly(name) {
		properties["dataOmitted"] = map[string]any{"const": true}
	}
	return map[string]any{"type": "object", "properties": properties, "required": []string{"status"}}
}

func resolveOutputSchema(name string) (*jsonschema.Resolved, error) {
	body, err := json.Marshal(outputSchema(name))
	if err != nil {
		return nil, err
	}
	var parsed jsonschema.Schema
	if err := json.Unmarshal(body, &parsed); err != nil {
		return nil, err
	}
	return parsed.Resolve(nil)
}

var outputContracts sync.Map // tool name -> *jsonschema.Resolved

// checkOutput applies a tool's full output contract to one result body.
func checkOutput(name string, body json.RawMessage) error {
	cached, ok := outputContracts.Load(name)
	if !ok {
		resolved, err := resolveOutputSchema(name)
		if err != nil {
			return err
		}
		cached, _ = outputContracts.LoadOrStore(name, resolved)
	}
	var value any
	if err := json.Unmarshal(body, &value); err != nil {
		return errors.New("result is not JSON")
	}
	if err := cached.(*jsonschema.Resolved).Validate(&value); err != nil {
		return err
	}
	return checkResultContract(name, body)
}
