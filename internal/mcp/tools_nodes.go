// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"cmp"
	"context"
	"maps"
	"net/url"
	"reflect"
	"slices"
	"strconv"
	"strings"

	"github.com/MeshCore-Beacon/beacon-server/internal/api"
)

func (s *service) addNodeTools() {
	addTool(s, "beacon_find_entity", "Find a node or observer",
		"Look up nodes and observers by name, UUID or public key. Use it to see what a name could mean or whether something exists; the other tools take names directly. Up to 10, exact matches first.",
		s.findEntity)
	addTool(s, "beacon_search_nodes", "Search nodes",
		"List nodes with filters: area, type, name, scope or poller role. Use it to browse an area. A page is not a total; beacon_get_network_overview counts nodes by type. For one known node use beacon_get_node.",
		s.searchNodes)
	addTool(s, "beacon_get_node", "Get a node",
		"Everything about one node in a single call: type, location, last heard, clock state and neighbors, how much it was heard over the last 24h or 7d, who polls it, what it polls itself if it is a poller, and its newest hour of telemetry. Start here for any question about a node, such as how it is doing or why it seems down. Each part is available, no_samples, unavailable (the read failed), unknown (activity: records are missing, so silence cannot be told) or excluded (telemetry: only untrusted readings).",
		s.getNode)
	addToolReturning(s, "beacon_get_node_history", "Node history",
		"One node over time. kind=activity: how often packets it originated were heard by any observer, in total and per hour; use it to see when a node went quiet or how busy it is. kind=telemetry: battery, temperature, uptime and sensor readings, which only polled nodes have. A missing value was not reported and is not zero.",
		envelopeOf[nodeHistoryData](), s.getNodeHistory)
	addTool(s, "beacon_list_latest_telemetry", "Latest telemetry of polled nodes",
		"The most recent battery and temperature reading of every polled node in an area, with the node's name and when it was sampled. For low batteries use sort batteryMv: the server ranks every node before it applies limit.",
		s.listLatestTelemetry)
}

type findEntityInput struct {
	areaInput
	Query string `json:"query" jsonschema:"Name (partial is fine), UUID, or public key or key prefix."`
	Kind  string `json:"kind,omitempty" enum:"node,observer" jsonschema:"What to look for. Default both."`
}

func (s *service) findEntity(ctx context.Context, in findEntityInput) (*envelope, error) {
	q, err := s.inArea(ctx, in.areaInput)
	if err != nil {
		return nil, err
	}
	found, err := s.findEntities(ctx, in.Kind, in.Query, q.params, 10)
	if err != nil {
		return nil, err
	}
	if len(found.Items) == 0 {
		return nil, s.noEntity(ctx, in.Kind, in.Query, q)
	}
	env := &envelope{Data: candidates(found.Items), Query: cleanString(in.Query, 80), Scope: q.scope, HasMore: &found.HasMore,
		Notes: []string{untrustedNote}, Summary: strconv.Itoa(len(found.Items)) + " match(es), best first. Pass an id to the other tools."}
	if found.HasMore {
		env.Summary += " More match: give a longer name or an area."
	}
	return env, nil
}

type searchNodesInput struct {
	areaInput
	Name   string `json:"name,omitempty" jsonschema:"Partial, case-insensitive name."`
	Type   string `json:"type,omitempty" enum:"companion,repeater,room_server,sensor" jsonschema:"Node type."`
	Scope  string `json:"scope,omitempty" jsonschema:"Transport scope, e.g. #bc."`
	Poller *bool  `json:"poller,omitempty" jsonschema:"true for nodes that poll others, false for the rest."`
	Sort   string `json:"sort,omitempty" enum:"lastSeen,name,type,neighbors" jsonschema:"Order. Default lastSeen, newest first."`
	Order  string `json:"order,omitempty" enum:"asc,desc" jsonschema:"Direction."`
	limitInput
	cursorInput
	detailInput
}

func (s *service) searchNodes(ctx context.Context, in searchNodesInput) (*envelope, error) {
	q, err := s.inArea(ctx, in.areaInput)
	if err != nil {
		return nil, err
	}
	if err := q.page(in.limit(), in.Cursor); err != nil {
		return nil, err
	}
	q.name(in.Name)
	q.text("typeName", in.Type)
	q.text("scope", in.Scope)
	q.flag("poller", in.Poller)
	q.text("sort", in.Sort)
	q.text("order", in.Order)
	return s.list(ctx, "/nodes", q, in.limit(), in.detailed(), "node(s)")
}

type getNodeInput struct {
	nodeInput
	Range         string `json:"range,omitempty" enum:"24h,168h" jsonschema:"Window for activity. Default 24h."`
	NeighborLimit *int   `json:"neighborLimit,omitempty" min:"0" max:"50" jsonschema:"Neighbors to include, 0-50. Default 10."`
	detailInput
}

func (getNodeInput) smaller() string { return "a lower neighborLimit" }

func (s *service) getNode(ctx context.Context, in getNodeInput) (*envelope, error) {
	e, err := s.node(ctx, in.nodeInput)
	if err != nil {
		return nil, err
	}
	details, err := s.fetch(ctx, e.path(""), nil, in.detailed())
	if err != nil {
		return nil, err
	}
	node, notes := details.object(), []string{untrustedNote}
	most := 10
	if in.NeighborLimit != nil {
		most = *in.NeighborLimit
	}
	if all := trimList(node, "neighbors", most); all > most {
		notes = append(notes, strconv.Itoa(all)+" neighbors are known; only the first "+strconv.Itoa(most)+" are shown.")
	}
	if name, _ := node["name"].(string); name != "" {
		e.Name = name
	}
	data := map[string]any{"node": node}

	if act, err := s.nodeActivity(ctx, e, cmp.Or(in.Range, "24h")); err != nil {
		data["activity"] = lost(err)
	} else {
		data["activity"] = part(act.Summary.Observations > 0, activityTotals(&act))
		if act.Summary.Observations == 0 && activityCoverage(&act) != coverageComplete {
			data["activity"].(map[string]any)["status"] = "unknown"
		}
	}

	var polling api.NodePolling
	if err := s.read(ctx, e.path("/polling"), nil, &polling); err != nil {
		data["polling"] = lost(err)
	} else {
		detail, err := shapeValue(polling, in.detailed())
		if err != nil {
			return nil, err
		}
		data["polling"] = part(polling.Polled, map[string]any{"polledBy": detail.value})
	}

	var poller api.NodePoller
	if err := s.read(ctx, e.path("/poller"), nil, &poller); err != nil {
		data["poller"] = lost(err)
	} else if poller.Claim != nil || poller.Readings24h > 0 { // most nodes poll nothing
		polls, err := shapeValue(poller, in.detailed())
		if err != nil {
			return nil, err
		}
		data["poller"] = part(true, map[string]any{"polls": polls.value})
	}

	var tel api.NodeTelemetry
	if err := s.read(ctx, e.path("/telemetry"), url.Values{"range": {"24h"}}, &tel); err != nil {
		data["telemetry"] = lost(err)
	} else {
		found := map[string]any{"range": "24h", "hoursWithReadings": len(tel.Points), "latestSampleAt": isoOrNil(polling.LatestReadingAt)}
		if n := len(tel.Points); n > 0 {
			hour, err := shapeValue(tel.Points[n-1], in.detailed())
			if err != nil {
				return nil, err
			}
			found["latestHourAverage"] = hour.value
		}
		telemetry := part(len(tel.Points) > 0, found)
		if note := excludedReadings(&tel); note != "" {
			telemetry["status"], telemetry["untrustedReadings"] = "excluded", tel.UntrustedReadings
			notes = append(notes, note)
		}
		data["telemetry"] = telemetry
	}
	return &envelope{Data: data, Scope: e.query().scope, Links: s.nodeLinks(e.ID), Notes: notes,
		Summary: "Node " + e.label() + ". lastSeen is when an observer last received something from it, not whether it can be reached now. Being polled means a reading was stored at some point, not that polling works now. latestHourAverage averages an hour; latestSampleAt is the newest reading."}, nil
}

// trimList cuts the list in a field to its first max items and returns how many there were.
func trimList(m map[string]any, field string, max int) int {
	list, _ := m[field].([]any)
	if len(list) > max {
		m[field] = list[:max]
	}
	return len(list)
}

type nodeHistoryInput struct {
	nodeInput
	Kind             string `json:"kind" enum:"activity,telemetry" jsonschema:"What to show over time."`
	Range            string `json:"range,omitempty" jsonschema:"Trailing window. activity: 1h to 720h, default 24h. telemetry: 24h, 72h, 168h (default) or 720h."`
	Interval         string `json:"interval,omitempty" enum:"1h,6h,24h" jsonschema:"telemetry: bucket size. Defaults to fit the range."`
	Field            string `json:"field,omitempty" jsonschema:"telemetry: only this field, e.g. batteryMv, temperatureC or a sensor field such as humidityPct."`
	SensorChannel    int    `json:"sensorChannel,omitempty" min:"1" max:"255" jsonschema:"telemetry: only this sensor channel."`
	IncludeUntrusted bool   `json:"includeUntrusted,omitempty" jsonschema:"telemetry: also readings from observers with no advert evidence for the node."`
	Detail           string `json:"detail,omitempty" enum:"concise,detailed" jsonschema:"activity: detailed adds signal and hops per hour. Default concise. Times are ISO 8601 in both."`
}

func (in nodeHistoryInput) detailed() bool { return in.Detail == "detailed" }

// bulky is false for telemetry: its answer is the same in both modes.
func (in nodeHistoryInput) bulky() bool { return in.detailed() && in.Kind == "activity" }

func (in nodeHistoryInput) smaller() string {
	if in.Kind == "telemetry" {
		return "a shorter range, a longer interval, or field for one reading"
	}
	return "a shorter range"
}

// nodeHistoryData holds the kind of history that was asked for.
type nodeHistoryData struct {
	Activity  *nodeActivityData  `json:"activity,omitempty"`
	Telemetry *nodeTelemetryData `json:"telemetry,omitempty"`
}

func (s *service) getNodeHistory(ctx context.Context, in nodeHistoryInput) (*envelope, error) {
	if in.Kind == "telemetry" {
		return s.nodeTelemetryHistory(ctx, in)
	}
	if err := refuse("kind activity", option{"interval", in.Interval != ""}, option{"field", in.Field != ""},
		option{"sensorChannel", in.SensorChannel != 0}, option{"includeUntrusted", in.IncludeUntrusted}); err != nil {
		return nil, err
	}
	return s.nodeActivityHistory(ctx, in)
}

// nodeActivityData counts how often packets a node originated were heard. Times are ISO 8601 UTC.
type nodeActivityData struct {
	Observations         *int64              `json:"observations,omitempty" jsonschema:"absent when nothing about the window is known"`
	DistinctPacketHashes *int64              `json:"distinctPacketHashes,omitempty" jsonschema:"absent when older records are gone"`
	LastHeardAt          string              `json:"lastHeardAt,omitempty"`
	SNRAvg               *float64            `json:"snrAvg,omitempty"`
	RSSIAvg              *float64            `json:"rssiAvg,omitempty"`
	HopAvg               *float64            `json:"hopAvg,omitempty"`
	LatestKnown          *nodeActivityLatest `json:"latestKnown,omitempty" jsonschema:"the packet first heard most recently, maybe before the window; lastHeardAt can be later, from an older packet heard again"`
	Points               []nodeActivityPoint `json:"points,omitempty"`
}

type nodeActivityLatest struct {
	PacketHash string `json:"packetHash"`
	HeardAt    string `json:"heardAt"`
}

type nodeActivityPoint struct {
	Hour         string   `json:"hour"`
	Observations int64    `json:"observations"`
	SNRAvg       *float64 `json:"snrAvg,omitempty"`
	RSSIAvg      *float64 `json:"rssiAvg,omitempty"`
	HopAvg       *float64 `json:"hopAvg,omitempty"`
}

func newActivityData(act *api.NodeActivity, detailed bool) *nodeActivityData {
	sum := act.Summary
	d := &nodeActivityData{DistinctPacketHashes: sum.DistinctPackets, SNRAvg: sum.SNRAvg, RSSIAvg: sum.RSSIAvg, HopAvg: sum.HopAvg}
	if sum.Observations > 0 || activityCoverage(act) != coverageNone {
		d.Observations = &sum.Observations
	}
	if sum.LastHeardAt != nil {
		d.LastHeardAt = isoTime(*sum.LastHeardAt)
	}
	if act.Latest != nil {
		d.LatestKnown = &nodeActivityLatest{PacketHash: act.Latest.PacketHash, HeardAt: isoTime(act.Latest.HeardAt)}
	}
	for _, p := range act.Points {
		point := nodeActivityPoint{Hour: isoTime(p.T), Observations: p.Observations}
		if detailed {
			point.SNRAvg, point.RSSIAvg, point.HopAvg = p.SNRAvg, p.RSSIAvg, p.HopAvg
		}
		d.Points = append(d.Points, point)
	}
	return d
}

// activityParams asks for exactly the trailing range given, 24h when empty. Without exact the server starts at the
// next whole hour, so whatever was heard in the first part-hour would be missing.
func activityParams(trailing string) url.Values {
	params := url.Values{"exact": {"true"}}
	if trailing != "" {
		params.Set("range", trailing)
	}
	return params
}

// nodeActivity reads what was heard from a node over a trailing range.
func (s *service) nodeActivity(ctx context.Context, e *entity, trailing string) (act api.NodeActivity, err error) {
	err = s.read(ctx, e.path("/activity"), activityParams(trailing), &act)
	return act, err
}

func activityWindow(act *api.NodeActivity) span { return span{act.WindowStart, act.WindowEnd} }

func unknownActivity(act *api.NodeActivity) *span {
	return unknownIn(activityWindow(act), act.RolledUntil, act.RawFrom)
}

// activityCoverage is how much of the window asked for is known. Besides a gap inside it, its beginning can be lost.
func activityCoverage(act *api.NodeActivity) string {
	gap := unknownActivity(act)
	switch {
	case gap != nil && *gap == activityWindow(act):
		return coverageNone
	case gap != nil || act.RequestedStart != nil:
		return coveragePartial
	}
	return coverageComplete
}

const lostBeginning = "Records before since are gone, so what was heard between requestedSince and since is unknown, not zero."

// activityTotals is an activity answer without its points, and the window the totals are over.
func activityTotals(act *api.NodeActivity) map[string]any {
	summary := newActivityData(act, false)
	summary.Points = nil
	out := map[string]any{"since": isoTime(act.WindowStart), "until": isoTime(act.WindowEnd), "coverage": activityCoverage(act), "summary": summary}
	if act.RequestedStart != nil {
		out["requestedSince"] = isoTime(*act.RequestedStart)
	}
	unknownActivity(act).describe(out)
	return out
}

func (s *service) nodeActivityHistory(ctx context.Context, in nodeHistoryInput) (*envelope, error) {
	e, err := s.node(ctx, in.nodeInput)
	if err != nil {
		return nil, err
	}
	act, err := s.nodeActivity(ctx, e, in.Range)
	if err != nil {
		return nil, err
	}
	q := e.query()
	q.scope["range"] = act.Range
	q.covered(activityWindow(&act))
	env := &envelope{Data: nodeHistoryData{Activity: newActivityData(&act, in.detailed())}, Scope: q.scope, Quality: map[string]any{"coverage": activityCoverage(&act)},
		Summary: "Hearings of packets the node originated, by any observer. Compare observations with distinctPacketHashes: one packet can be heard many times."}
	if act.RequestedStart != nil {
		env.Scope["requestedSince"] = isoTime(*act.RequestedStart)
		env.Notes = append(env.Notes, lostBeginning)
	}
	unknownActivity(&act).flag(env)
	return env, nil
}

// nodeTelemetryData is the REST answer with its times written out. Units are in the field names.
type nodeTelemetryData struct {
	api.NodeTelemetry
	Points []nodeTelemetryPoint `json:"points"`
}

type nodeTelemetryPoint struct {
	api.NodeTelemetryPoint
	T string `json:"t" jsonschema:"bucket start, ISO 8601 UTC"`
}

func (s *service) nodeTelemetryHistory(ctx context.Context, in nodeHistoryInput) (*envelope, error) {
	if in.Field != "" {
		if names := readingNames(); !slices.Contains(names, in.Field) {
			return nil, errInvalid("field must be one of %s.", strings.Join(names, ", "))
		}
	}
	e, err := s.node(ctx, in.nodeInput)
	if err != nil {
		return nil, err
	}
	q := e.query()
	q.text("range", in.Range)
	q.text("interval", in.Interval)
	if in.IncludeUntrusted {
		q.text("include", "untrusted")
	}
	var tel api.NodeTelemetry
	if err := s.read(ctx, e.path("/telemetry"), q.params, &tel); err != nil {
		return nil, err
	}
	data := &nodeTelemetryData{NodeTelemetry: tel, Points: []nodeTelemetryPoint{}}
	for _, p := range tel.Points {
		if narrow(&p, in.Field, in.SensorChannel) {
			data.Points = append(data.Points, nodeTelemetryPoint{NodeTelemetryPoint: p, T: isoTime(p.T)})
		}
	}
	env := &envelope{Data: nodeHistoryData{Telemetry: data}, Scope: q.scope, Summary: "Telemetry history."}
	if in.Field != "" {
		env.Scope["field"] = in.Field
	}
	if in.SensorChannel != 0 {
		env.Scope["sensorChannel"] = in.SensorChannel
	}
	if note := excludedReadings(&tel); note != "" {
		env.Notes = append(env.Notes, note)
	} else if (in.Field != "" || in.SensorChannel != 0) && len(data.Points) == 0 {
		env.Notes = append(env.Notes, "No reading in this window carried that field or channel. That means not reported, not zero.")
	}
	return env, nil
}

// excludedReadings explains a telemetry answer that is empty only because its readings were left out.
func excludedReadings(tel *api.NodeTelemetry) string {
	if len(tel.Points) > 0 || tel.UntrustedReadings == 0 {
		return ""
	}
	return strconv.Itoa(tel.UntrustedReadings) + " telemetry reading(s) were left out: the observers that reported them have no advert evidence for this node. beacon_get_node_history with kind telemetry and includeUntrusted true shows them."
}

// narrow cuts a telemetry point down to one field, one sensor channel or both, and reports whether the point has
// such a reading. A channel leaves only that channel's readings: the node's own are not on any. Without either the
// point stays as it is.
func narrow(p *api.NodeTelemetryPoint, field string, channel int) bool {
	if field == "" && channel == 0 {
		return true
	}
	wanted := func(name string) bool { return field == "" || name == field || name == neededBy[field] }
	sensors := p.Sensors
	p.Sensors = nil
	found := keepReadings(p, func(name string) bool { return channel == 0 && wanted(name) }, field)
	for _, sensor := range sensors {
		if (channel == 0 || sensor.Channel == channel) && keepReadings(&sensor, wanted, field) {
			p.Sensors, found = append(p.Sensors, sensor), true
		}
	}
	return found
}

// neededBy names the field a reading cannot be judged without.
var neededBy = map[string]string{
	"airtimeTxSecs": "counterSpanSecs", "airtimeRxSecs": "counterSpanSecs", "packetsReceived": "counterSpanSecs",
	"packetsSent": "counterSpanSecs", "receiveErrors": "counterSpanSecs", "iaq": "iaqAccuracy",
}

// keepReadings clears the readings of a point or sensor that are not wanted. It reports whether field has a value,
// or any reading when field is empty.
func keepReadings(of any, wanted func(name string) bool, field string) (found bool) {
	for name, v := range readings(reflect.ValueOf(of).Elem()) {
		if !wanted(name) {
			v.SetZero()
		} else if !v.IsNil() && (field == "" || name == field) {
			found = true
		}
	}
	return found
}

// readings are the optional values of a point or sensor by JSON name: its pointers. The rest says when and where.
func readings(v reflect.Value) map[string]reflect.Value {
	out := map[string]reflect.Value{}
	for f, value := range v.Fields() {
		if value.Kind() == reflect.Pointer {
			name, _, _ := strings.Cut(f.Tag.Get("json"), ",")
			out[name] = value
		}
	}
	return out
}

// readingNames are the fields telemetry can be narrowed to.
func readingNames() []string {
	names := slices.Collect(maps.Keys(readings(reflect.ValueOf(api.NodeTelemetryPoint{}))))
	names = slices.AppendSeq(names, maps.Keys(readings(reflect.ValueOf(api.NodeSensor{}))))
	slices.Sort(names)
	return slices.Compact(names)
}

type latestTelemetryInput struct {
	areaInput
	Sort  string `json:"sort,omitempty" enum:"batteryMv,temperatureC,sampledAt" jsonschema:"Rank by this field; nodes that did not report it are left out and counted."`
	Order string `json:"order,omitempty" enum:"asc,desc" jsonschema:"With sort: asc (default) is lowest or oldest first."`
	limitInput
	detailInput
}

func (s *service) listLatestTelemetry(ctx context.Context, in latestTelemetryInput) (*envelope, error) {
	if in.Sort == "" && in.Order != "" {
		return nil, errInvalid("order needs sort.")
	}
	q, err := s.inArea(ctx, in.areaInput)
	if err != nil {
		return nil, err
	}
	q.text("names", "true")
	var latest api.NodeLatestReadings
	if err := s.read(ctx, "/nodes/telemetry/latest", q.params, &latest); err != nil {
		return nil, err
	}
	rows := latest.Items
	if in.Sort != "" {
		q.scope["sort"], q.scope["order"] = in.Sort, cmp.Or(in.Order, "asc")
		rows = rankReadings(latest, in.Sort, in.Order == "desc")
	}
	total := len(rows)
	rows = rows[:min(total, in.limit())]
	sh, err := shapeValue(rows, in.detailed())
	if err != nil {
		return nil, err
	}
	env := &envelope{Data: sh.value, Scope: q.scope, Notes: []string{untrustedNote},
		Page:    &pageInfo{Total: &total, Returned: new(len(rows)), Truncated: len(rows) < total},
		Summary: strconv.Itoa(len(rows)) + " of " + strconv.Itoa(total) + " polled node(s)."}
	if without := len(latest.Items) - total; without > 0 {
		env.Quality = map[string]any{"withoutValue": without}
		env.Summary += " " + strconv.Itoa(without) + " more did not report " + in.Sort + " in their latest reading; that is not zero."
	}
	return env, nil
}

// part makes one section of a diagnosis: available or no_samples, then what was found. No samples is an answer
// about the radio; unavailable, which lost gives, is not. Neither are unknown and excluded, which callers set when
// nothing was found but records are missing or were left out.
func part(has bool, found map[string]any) map[string]any {
	out := map[string]any{"status": "no_samples"}
	if has {
		out["status"] = "available"
	}
	for k, v := range found {
		if v != nil {
			out[k] = v
		}
	}
	return out
}

// lost is a section whose read failed. The others still count, so the diagnosis goes on.
func lost(err error) map[string]any {
	out := map[string]any{"status": "unavailable"}
	if ce, ok := err.(*callError); ok {
		out["code"], out["message"] = ce.Code, ce.Message
		if ce.RetryAfter > 0 {
			out["retryAfterSeconds"] = ce.RetryAfter
		}
	}
	return out
}

func isoOrNil(ms *int64) any {
	if ms == nil {
		return nil
	}
	return isoTime(*ms)
}

// rankReadings returns the readings that carry field (batteryMv, temperatureC or sampledAt), sorted by it and then
// by node ID, so ties hold still.
func rankReadings(r api.NodeLatestReadings, field string, desc bool) []api.NodeLatestReading {
	value := func(r api.NodeLatestReading) (float64, bool) {
		switch {
		case field == "sampledAt":
			return float64(r.SampledAt), true
		case field == "batteryMv" && r.BatteryMV != nil:
			return float64(*r.BatteryMV), true
		case field == "temperatureC" && r.TemperatureC != nil:
			return float64(*r.TemperatureC), true
		}
		return 0, false
	}
	kept := []api.NodeLatestReading{}
	for _, row := range r.Items {
		if _, ok := value(row); ok {
			kept = append(kept, row)
		}
	}
	slices.SortFunc(kept, func(a, b api.NodeLatestReading) int {
		x, _ := value(a)
		y, _ := value(b)
		if desc {
			x, y = y, x
		}
		return cmp.Or(cmp.Compare(x, y), cmp.Compare(a.NodeID.String(), b.NodeID.String()))
	})
	return kept
}
