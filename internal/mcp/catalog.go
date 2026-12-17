// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"encoding/json"
	"fmt"
	"math"
	"net/url"
	"sort"
	"strconv"
	"strings"
)

// Operation is one public REST read that MCP may call.
type Operation struct {
	ID      string  `json:"id"`
	Path    string  `json:"path"` // relative to /api/v1
	Summary string  `json:"summary"`
	Params  []Param `json:"parameters,omitempty"`
}

// Param is one path or query parameter, described by the Swagger document.
type Param struct {
	Name        string   `json:"name"`
	In          string   `json:"in"` // path or query
	Type        string   `json:"type"`
	Required    bool     `json:"required,omitempty"`
	Description string   `json:"description,omitempty"`
	Enum        []string `json:"enum,omitempty"`
	Min         *float64 `json:"minimum,omitempty"`
	Max         *float64 `json:"maximum,omitempty"`
	UpstreamMax *float64 `json:"upstreamMaximum,omitempty"`
}

// Catalog is the reviewed list of reads MCP exposes: operation ID to path. This list, not Swagger,
// decides what is reachable. A new public route must be added here (or to Excluded) on purpose.
var Catalog = map[string]string{
	"brokers.list":             "/brokers",
	"brokers.sources":          "/brokers/sources",
	"channels.list":            "/channels",
	"channels.get":             "/channels/{channelID}",
	"channels.messages":        "/channels/{channelID}/messages",
	"iatas.list":               "/iatas",
	"iatas.get":                "/iatas/{iata}",
	"iatas.border":             "/iatas/{iata}/border",
	"info.get":                 "/info",
	"messages.list":            "/messages",
	"messages.backfill":        "/messages/backfill",
	"nodes.list":               "/nodes",
	"nodes.latestTelemetry":    "/nodes/telemetry/latest",
	"nodes.get":                "/nodes/{nodeId}",
	"nodes.activity":           "/nodes/{nodeId}/activity",
	"nodes.neighbors":          "/nodes/{nodeId}/neighbors",
	"nodes.observations":       "/nodes/{nodeId}/observations",
	"nodes.poller":             "/nodes/{nodeId}/poller",
	"nodes.polling":            "/nodes/{nodeId}/polling",
	"nodes.reach":              "/nodes/{nodeId}/reach",
	"nodes.telemetry":          "/nodes/{nodeId}/telemetry",
	"observers.list":           "/observers",
	"observers.directory":      "/observers/directory",
	"observers.get":            "/observers/{observerId}",
	"observers.activity":       "/observers/{observerId}/activity",
	"observers.adverts":        "/observers/{observerId}/adverts",
	"observers.telemetry":      "/observers/{observerId}/telemetry",
	"packets.list":             "/packets",
	"packets.backfill":         "/packets/backfill",
	"packets.get":              "/packets/{packetHash}",
	"regions.list":             "/regions",
	"regions.get":              "/regions/{regionId}",
	"routes.list":              "/routes",
	"routes.carriers":          "/routes/carriers",
	"routes.cross":             "/routes/cross",
	"routes.crossings":         "/routes/crossings",
	"routes.search":            "/routes/search",
	"routes.evidence":          "/routes/{iata}/{pathKey}/observations",
	"scopes.list":              "/scopes",
	"scopes.get":               "/scopes/{name}",
	"stats.clockDrift":         "/stats/clock-drift",
	"stats.nodeTypes":          "/stats/node-types",
	"stats.observations":       "/stats/observations",
	"stats.observerComparison": "/stats/observer-comparison",
	"stats.overview":           "/stats/overview",
	"stats.paths":              "/stats/paths",
	"stats.payloadBreakdown":   "/stats/payload-breakdown",
	"stats.radioPresets":       "/stats/radio-presets",
	"stats.scopes":             "/stats/scopes",
	"stats.series":             "/stats/series",
	"stats.signal":             "/stats/signal",
	"stats.topAdvertisers":     "/stats/top-advertisers",
	"stats.topNodes":           "/stats/top-nodes",
	"stats.topObservers":       "/stats/top-observers",
	"stats.topTalkers":         "/stats/top-talkers",
	"traces.list":              "/traces",
	"traces.get":               "/traces/{tag}",
}

// maxOperationLimit caps a list read made through beacon_call_operation.
const maxOperationLimit = 50

// loadOperations joins the catalog with the Swagger document's summaries and parameters.
func loadOperations(swaggerJSON string) (map[string]*Operation, error) {
	var doc struct {
		Paths map[string]map[string]struct {
			Summary    string `json:"summary"`
			Parameters []struct {
				Name        string   `json:"name"`
				In          string   `json:"in"`
				Type        string   `json:"type"`
				Required    bool     `json:"required"`
				Description string   `json:"description"`
				Enum        []any    `json:"enum"`
				Minimum     *float64 `json:"minimum"`
				Maximum     *float64 `json:"maximum"`
			} `json:"parameters"`
		} `json:"paths"`
	}
	if err := json.Unmarshal([]byte(swaggerJSON), &doc); err != nil {
		return nil, fmt.Errorf("mcp: read swagger: %w", err)
	}
	ops := make(map[string]*Operation, len(Catalog))
	for id, path := range Catalog {
		get, ok := doc.Paths[path]["get"]
		if !ok {
			return nil, fmt.Errorf("mcp: catalog operation %s (%s) is not a documented GET", id, path)
		}
		op := &Operation{ID: id, Path: path, Summary: get.Summary}
		for _, p := range get.Parameters {
			if p.In != "path" && p.In != "query" {
				continue
			}
			param := Param{Name: p.Name, In: p.In, Type: p.Type, Required: p.Required, Description: p.Description, Min: p.Minimum, Max: p.Maximum}
			for _, e := range p.Enum {
				param.Enum = append(param.Enum, fmt.Sprint(e))
			}
			op.Params = append(op.Params, param)
		}
		ops[id] = op
	}
	return ops, nil
}

func sortedOperationIDs(ops map[string]*Operation) []string {
	ids := make([]string, 0, len(ops))
	for id := range ops {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}

// build turns caller arguments into a path and query, accepting only the operation's documented
// parameters and checking each value's type and range.
func (op *Operation) build(args map[string]any) (string, url.Values, error) {
	known := map[string]Param{}
	for _, p := range op.Params {
		known[p.Name] = p
	}
	for name := range args {
		if _, ok := known[name]; !ok {
			return "", nil, errInvalid("%s has no parameter %q. Use beacon_list_operations to see its parameters.", op.ID, name)
		}
	}
	path, query := op.Path, url.Values{}
	for _, p := range op.Params {
		raw, given := args[p.Name]
		if !given || raw == nil {
			if p.Required {
				return "", nil, errInvalid("%s needs %q.", op.ID, p.Name)
			}
			continue
		}
		value, err := paramString(p, raw)
		if err != nil {
			return "", nil, err
		}
		if p.Name == "limit" {
			if n, _ := strconv.Atoi(value); n > maxOperationLimit {
				return "", nil, errInvalid("limit may be at most %d here. Page with the cursor for more.", maxOperationLimit)
			}
		}
		if p.In == "path" {
			// A scope's literal leading # is data, not a URI fragment; escape
			// it as a path segment. Other path parameters remain restricted.
			if value == "" || value == "." || value == ".." || strings.ContainsAny(value, "/?") || strings.Contains(value, "#") && !(op.ID == "scopes.get" && p.Name == "name") {
				return "", nil, errInvalid("%q is not a valid value for %s.", value, p.Name)
			}
			path = strings.Replace(path, "{"+p.Name+"}", url.PathEscape(value), 1)
			continue
		}
		query.Set(p.Name, value)
	}
	for _, p := range op.Params {
		if p.Name == "limit" && query.Get("limit") == "" {
			query.Set("limit", strconv.Itoa(defaultLimit))
		}
	}
	return path, query, nil
}

func paramString(p Param, raw any) (string, error) {
	var out string
	switch p.Type {
	case "integer":
		n, ok := exactInteger(raw)
		if !ok {
			return "", errInvalid("%s must be a whole number within the safe integer range.", p.Name)
		}
		f := float64(n)
		if p.Min != nil && f < *p.Min || p.Max != nil && f > *p.Max && p.Name != "limit" {
			return "", errInvalid("%s is out of range.", p.Name)
		}
		out = strconv.FormatInt(n, 10)
	case "number":
		var f float64
		switch v := raw.(type) {
		case float64:
			f = v
		case json.Number:
			parsed, err := v.Float64()
			if err != nil {
				return "", errInvalid("%s must be a finite number.", p.Name)
			}
			f = parsed
		case string:
			parsed, err := strconv.ParseFloat(strings.TrimSpace(v), 64)
			if err != nil {
				return "", errInvalid("%s must be a number.", p.Name)
			}
			f = parsed
		default:
			return "", errInvalid("%s must be a number.", p.Name)
		}
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return "", errInvalid("%s must be a finite number.", p.Name)
		}
		if p.Min != nil && f < *p.Min || p.Max != nil && f > *p.Max && p.Name != "limit" {
			return "", errInvalid("%s is out of range.", p.Name)
		}
		out = strconv.FormatFloat(f, 'f', -1, 64)
	case "boolean":
		switch v := raw.(type) {
		case bool:
			out = strconv.FormatBool(v)
		case string:
			if v != "true" && v != "false" {
				return "", errInvalid("%s must be true or false.", p.Name)
			}
			out = v
		default:
			return "", errInvalid("%s must be true or false.", p.Name)
		}
	default:
		v, ok := raw.(string)
		if !ok {
			return "", errInvalid("%s must be a string.", p.Name)
		}
		if len(v) > 512 {
			return "", errInvalid("%s is too long.", p.Name)
		}
		out = v
	}
	if len(p.Enum) > 0 {
		for _, e := range p.Enum {
			if e == out {
				return out, nil
			}
		}
		return "", errInvalid("%s must be one of: %s.", p.Name, strings.Join(p.Enum, ", "))
	}
	return out, nil
}
