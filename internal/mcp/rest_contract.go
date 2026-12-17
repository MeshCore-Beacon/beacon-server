// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"bytes"
	"encoding/json"
	"math"
	"net/url"
	"strconv"
	"strings"

	"github.com/MeshCore-Beacon/beacon-server/internal/api"
)

// These are the semantic anchors used by MCP, not a second copy of the full
// public REST schemas. Additional upstream fields are retained unchanged.
// Validate before shaping, filtering, aggregation, or optional enrichment can
// discard evidence that the upstream returned malformed data.
type fieldKind uint8

const (
	stringField fieldKind = iota
	textField
	integerField
	countField
	booleanField
	objectField
	rowsField
	stringsField
)

type fields map[string]fieldKind

type readKind uint8

const (
	readObject readKind = iota
	readArray
	readPage
	readItems // non-pageable {items:[...]} response
	readStrings
)

type readContract struct {
	kind   readKind
	root   fields
	row    fields
	decode func(json.RawMessage) error
}

func objectRead(f fields) readContract { return readContract{kind: readObject, root: f} }
func arrayRead(f fields) readContract  { return readContract{kind: readArray, row: f} }
func pageRead(f fields) readContract   { return readContract{kind: readPage, row: f} }

func typedRead[T any](c readContract) readContract {
	c.decode = func(raw json.RawMessage) error {
		var data T
		return json.Unmarshal(raw, &data)
	}
	return c
}

// Every exposed REST operation must have an explicit response shape. A nil
// slice is a legitimate empty collection only on documented array fields.
var readContracts = map[string]readContract{
	"brokers.list":             arrayRead(fields{"name": textField, "connected": booleanField}),
	"brokers.sources":          arrayRead(fields{"name": textField}),
	"channels.get":             typedRead[api.Channel](objectRead(fields{"id": integerField})),
	"channels.list":            typedRead[api.ChannelPage](pageRead(fields{"id": integerField, "channelHash": textField})),
	"channels.messages":        typedRead[api.Page[api.ChannelMessage]](pageRead(fields{"id": integerField})),
	"iatas.border":             objectRead(fields{"type": textField, "geometry": objectField}),
	"iatas.get":                typedRead[api.IATA](objectRead(fields{"iata": textField})),
	"iatas.list":               typedRead[[]api.IATA](arrayRead(fields{"iata": textField})),
	"info.get":                 typedRead[api.Info](objectRead(fields{"serverVersion": textField, "features": objectField, "display": objectField, "limits": objectField})),
	"messages.backfill":        typedRead[[]api.ChannelMessage](arrayRead(fields{"id": integerField})),
	"messages.list":            typedRead[api.Page[api.ChannelMessage]](pageRead(fields{"id": integerField})),
	"nodes.activity":           typedRead[api.NodeActivity](objectRead(fields{"summary": objectField, "points": rowsField})),
	"nodes.get":                typedRead[api.Node](objectRead(fields{"id": textField})),
	"nodes.latestTelemetry":    typedRead[api.NodeLatestReadings](readContract{kind: readItems, row: fields{"nodeId": textField}}),
	"nodes.list":               typedRead[api.NodePage](pageRead(fields{"id": textField})),
	"nodes.neighbors":          typedRead[[]api.NodeNeighbor](arrayRead(fields{"id": textField})),
	"nodes.observations":       typedRead[api.Page[api.PacketObservationSummary]](pageRead(fields{"id": integerField, "packetHash": textField})),
	"nodes.poller":             typedRead[api.NodePoller](objectRead(fields{"readings24h": countField, "targets": rowsField})),
	"nodes.polling":            typedRead[api.NodePolling](objectRead(fields{"polled": booleanField})),
	"nodes.reach":              typedRead[api.NodeReach](objectRead(fields{"packets": countField, "areas": rowsField, "directions": rowsField})),
	"nodes.telemetry":          typedRead[api.NodeTelemetry](objectRead(fields{"range": textField, "points": rowsField})),
	"observers.activity":       typedRead[api.ObserverActivity](objectRead(fields{"range": textField, "points": rowsField})),
	"observers.adverts":        typedRead[api.Page[api.AdvertObservation]](pageRead(fields{"id": integerField, "packetHash": textField})),
	"observers.directory":      typedRead[api.ObserverDirectory](pageRead(fields{"id": textField, "observationCount": countField})),
	"observers.get":            typedRead[api.Observer](objectRead(fields{"id": textField})),
	"observers.list":           typedRead[api.ObserverPage](pageRead(fields{"id": textField})),
	"observers.telemetry":      typedRead[api.ObserverTelemetry](objectRead(fields{"range": textField, "points": rowsField})),
	"packets.backfill":         typedRead[[]api.PacketSummary](arrayRead(fields{"packetHash": textField})),
	"packets.get":              typedRead[api.Packet](objectRead(fields{"packetHash": textField})),
	"packets.list":             typedRead[api.PacketPage](pageRead(fields{"packetHash": textField})),
	"regions.get":              typedRead[api.Region](objectRead(fields{"id": integerField, "slug": textField, "iatas": stringsField})),
	"regions.list":             typedRead[[]api.Region](arrayRead(fields{"slug": textField, "id": integerField, "iatas": stringsField})),
	"routes.carriers":          typedRead[api.AreaCarriers](objectRead(fields{"packets": countField, "carriers": rowsField})),
	"routes.cross":             typedRead[[]api.CrossIATARoute](arrayRead(fields{"totalHops": countField})),
	"routes.crossings":         typedRead[api.Crossings](objectRead(fields{"crossingPackets": countField, "repeaters": rowsField})),
	"routes.evidence":          typedRead[api.RouteEvidence](pageRead(fields{"id": integerField})),
	"routes.list":              typedRead[[]api.KnownRoute](arrayRead(fields{"id": integerField, "lastSeen": integerField})),
	"routes.search":            typedRead[[]api.KnownRoute](arrayRead(fields{"id": integerField})),
	"scopes.get":               typedRead[api.ScopeDetail](objectRead(fields{"name": textField})),
	"scopes.list":              typedRead[[]string](readContract{kind: readStrings}),
	"stats.clockDrift":         typedRead[[]api.ClockDriftEntry](arrayRead(fields{"nodeId": textField, "clockDriftSeconds": integerField})),
	"stats.nodeTypes":          typedRead[[]api.NodeTypeCount](arrayRead(fields{"nodeType": integerField, "count": countField})),
	"stats.observations":       typedRead[[]api.ObservationPoint](arrayRead(fields{"hour": integerField, "observationCount": countField})),
	"stats.observerComparison": typedRead[api.ObserverComparison](objectRead(fields{"both": countField, "onlyA": countField, "onlyB": countField, "totalPackets": countField})),
	"stats.overview":           typedRead[api.StatsOverview](objectRead(fields{"since": integerField, "until": integerField, "windowHours": countField, "totalPackets": countField, "totalObservations": countField})),
	"stats.paths":              typedRead[api.PathStats](objectRead(fields{"since": integerField, "until": integerField, "receptions": countField, "pathLengths": rowsField})),
	"stats.payloadBreakdown":   typedRead[[]api.PayloadBreakdownItem](arrayRead(fields{"payloadType": integerField, "count": countField})),
	"stats.radioPresets":       typedRead[[]api.RadioPreset](arrayRead(fields{"preset": textField, "count": countField})),
	"stats.scopes":             typedRead[[]api.ScopeStats](arrayRead(fields{"name": textField, "packetCount": countField})),
	"stats.series":             typedRead[api.StatsSeries](objectRead(fields{"since": integerField, "until": integerField, "summary": objectField, "hours": rowsField})),
	"stats.signal":             typedRead[api.SignalStats](objectRead(fields{"since": integerField, "until": integerField, "receptions": countField})),
	"stats.topAdvertisers":     typedRead[[]api.TopAdvertiser](arrayRead(fields{"nodeId": textField, "advertCount": countField})),
	"stats.topNodes":           typedRead[[]api.TopNode](arrayRead(fields{"nodeId": textField, "observationCount": countField})),
	"stats.topObservers":       typedRead[[]api.TopObserver](arrayRead(fields{"observerId": textField, "observationCount": countField})),
	"stats.topTalkers":         typedRead[[]api.TopTalker](arrayRead(fields{"senderName": stringField, "messageCount": countField})),
	"traces.get":               typedRead[api.TraceDetail](objectRead(fields{"traceTag": textField, "packets": rowsField})),
	"traces.list":              typedRead[[]api.TraceTagSummary](arrayRead(fields{"traceTag": textField, "packetCount": countField})),
}

// Match the reviewed catalogue, preferring literal paths to parameterized
// routes. The input is an internally constructed path, not a caller URL.
func readOperation(path string) string {
	for id, template := range Catalog {
		if path == template {
			return id
		}
	}
	parts := strings.Split(path, "/")
	for id, template := range Catalog {
		pattern := strings.Split(template, "/")
		if len(parts) != len(pattern) {
			continue
		}
		match := true
		for i, part := range pattern {
			if strings.HasPrefix(part, "{") && strings.HasSuffix(part, "}") {
				if parts[i] == "" {
					match = false
				}
			} else if parts[i] != part {
				match = false
			}
		}
		if match {
			return id
		}
	}
	return ""
}

func malformedREST() *callError {
	return &callError{Code: codeInternal, Reason: "INVALID_UPSTREAM_RESPONSE", Message: "The server returned a missing or malformed response. No result or continuation was inferred from it."}
}

func missingREST() *callError {
	return &callError{Code: codeInternal, Reason: "UPSTREAM_DATA_MISSING", Message: "The server omitted data required by this operation. This is not an empty result."}
}

func validField(v any, kind fieldKind) bool {
	switch kind {
	case textField, stringField:
		s, ok := v.(string)
		return ok && (kind == stringField || strings.TrimSpace(s) != "")
	case integerField, countField:
		n, ok := v.(json.Number)
		if !ok {
			return false
		}
		i, err := n.Int64()
		return err == nil && (kind != countField || i >= 0)
	case booleanField:
		_, ok := v.(bool)
		return ok
	case objectField:
		m, ok := v.(map[string]any)
		return ok && len(m) > 0
	case rowsField, stringsField:
		if v == nil {
			return true // explicit nil slice, never an absent field
		}
		a, ok := v.([]any)
		if !ok {
			return false
		}
		for _, x := range a {
			if kind == rowsField && !validField(x, objectField) || kind == stringsField && !validField(x, textField) {
				return false
			}
		}
		return true
	}
	return false
}

// Validate required fields and normalize the explicitly present nil Go slices.
func checkRESTFields(m map[string]any, required fields, changed *bool) bool {
	if len(m) == 0 {
		return false
	}
	for key, kind := range required {
		v, exists := m[key]
		if !exists || !validField(v, kind) {
			return false
		}
		if v == nil && (kind == rowsField || kind == stringsField) {
			m[key] = []any{}
			*changed = true
		}
	}
	return true
}

func checkRESTRows(v any, required fields, changed *bool) ([]any, bool) {
	if v == nil {
		*changed = true
		return []any{}, true
	}
	rows, ok := v.([]any)
	if !ok {
		return nil, false
	}
	for _, v := range rows {
		row, ok := v.(map[string]any)
		if !ok || !checkRESTFields(row, required, changed) {
			return nil, false
		}
	}
	return rows, true
}

func validateRESTResponse(path string, raw json.RawMessage) (json.RawMessage, error) {
	id := readOperation(path)
	c, ok := readContracts[id]
	if !ok {
		return nil, malformedREST()
	}
	if len(bytes.TrimSpace(raw)) == 0 {
		// The border endpoint documents HTTP 204 for an existing area without
		// a border. decodeRead rejects an empty body on HTTP 200.
		if id == "iatas.border" {
			return nil, nil
		}
		return nil, missingREST()
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var data any
	if !json.Valid(raw) || dec.Decode(&data) != nil {
		return nil, malformedREST()
	}
	if data == nil && c.kind != readArray && c.kind != readStrings {
		return nil, missingREST()
	}
	if c.decode != nil && c.decode(raw) != nil {
		return nil, malformedREST()
	}
	changed := false
	switch c.kind {
	case readObject:
		m, ok := data.(map[string]any)
		if !ok || !checkRESTFields(m, c.root, &changed) {
			return nil, malformedREST()
		}
		if !checkRESTDetail(id, path, m, &changed) {
			return nil, malformedREST()
		}
	case readArray:
		rows, ok := checkRESTRows(data, c.row, &changed)
		if !ok {
			return nil, malformedREST()
		}
		data = rows
	case readStrings:
		if !validField(data, stringsField) {
			return nil, malformedREST()
		}
		if data == nil {
			data, changed = []any{}, true
		}
	case readPage, readItems:
		m, ok := data.(map[string]any)
		if !ok {
			return nil, malformedREST()
		}
		items, exists := m["items"]
		if !exists {
			return nil, malformedREST()
		}
		rows, ok := checkRESTRows(items, c.row, &changed)
		if !ok {
			return nil, malformedREST()
		}
		if c.kind == readPage {
			more, ok := m["hasMore"].(bool)
			if !ok || more && (len(rows) == 0 || !usableRESTCursor(m)) {
				return nil, malformedREST()
			}
		}
		m["items"] = rows
		if id == "routes.evidence" {
			route, ok := m["route"].(map[string]any)
			if !ok || !checkRESTFields(route, fields{"id": integerField, "iata": textField, "pathKey": textField}, &changed) {
				return nil, malformedREST()
			}
			parts := strings.Split(path, "/")
			if len(parts) != 5 || !strings.EqualFold(route["iata"].(string), parts[2]) || !strings.EqualFold(route["pathKey"].(string), parts[3]) {
				return nil, malformedREST()
			}
		}
	}
	if !changed {
		return raw, nil // preserve exact numbers and original wire representation
	}
	body, err := json.Marshal(data)
	if err != nil {
		return nil, malformedREST()
	}
	return body, nil
}

func usableRESTCursor(m map[string]any) bool {
	if v, ok := m["nextPageCursor"].(string); ok && v != "" {
		return true
	}
	n, ok := m["nextCursor"].(json.Number)
	if !ok {
		return false
	}
	i, err := n.Int64()
	return err == nil && i > 0
}

// Validate semantic relationships where missing fields would otherwise be
// interpreted as zero, or where a wrong identity would mislabel evidence.
func checkRESTDetail(id, path string, m map[string]any, changed *bool) bool {
	part := path[strings.LastIndex(path, "/")+1:]
	part, _ = url.PathUnescape(part)
	switch id {
	case "nodes.get", "observers.get":
		return strings.EqualFold(m["id"].(string), part)
	case "packets.get":
		return strings.EqualFold(m["packetHash"].(string), part)
	case "iatas.get":
		return strings.EqualFold(m["iata"].(string), part)
	case "scopes.get":
		return m["name"] == part
	case "traces.get":
		return strings.EqualFold(m["traceTag"].(string), part)
	case "channels.get", "regions.get":
		requested, err := strconv.ParseInt(part, 10, 64)
		actual, _ := m["id"].(json.Number).Int64()
		return err == nil && actual == requested
	case "stats.series":
		summary := m["summary"].(map[string]any)
		if !checkRESTFields(summary, fields{"observations": countField, "uniquePackets": countField}, changed) {
			return false
		}
		start, _ := m["since"].(json.Number).Int64()
		end, _ := m["until"].(json.Number).Int64()
		hours := m["hours"].([]any)
		if end < start || start%3600000 != 0 || end%3600000 != 0 || uint64(end)-uint64(start) != uint64(len(hours))*3600000 {
			return false
		}
		var previous int64
		for i, item := range hours {
			row := item.(map[string]any)
			if !checkRESTFields(row, fields{"hour": integerField, "status": textField}, changed) {
				return false
			}
			hour, _ := row["hour"].(json.Number).Int64()
			if hour%3600000 != 0 || i == 0 && hour != start || i > 0 && (previous > math.MaxInt64-3600000 || hour != previous+3600000) {
				return false
			}
			previous = hour
			switch row["status"] {
			case "complete":
				values, ok := row["values"].(map[string]any)
				if !ok || !checkRESTFields(values, fields{"observations": countField, "uniquePackets": countField, "activeObservers": countField}, changed) {
					return false
				}
			case "partial", "missing":
				if row["values"] != nil {
					return false
				}
			default:
				return false
			}
		}
	case "stats.overview":
		since, _ := m["since"].(json.Number).Int64()
		until, _ := m["until"].(json.Number).Int64()
		hours, _ := m["windowHours"].(json.Number).Int64()
		return since <= until && hours <= 24
	}
	return true
}
