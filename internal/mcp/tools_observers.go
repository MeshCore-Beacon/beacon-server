// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"cmp"
	"context"
	"encoding/json"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/MeshCore-Beacon/beacon-server/internal/api"
)

func (s *service) addObserverTools() {
	addTool(s, "beacon_search_observers", "Search observers",
		"List observers with filters: area, status, type, broker, name or scope. Use it to see which observers cover an area and whether they are online. Status is as last reported, not a live check. traffic=true ranks them by how much each reported in a time window (default the last 7 days, 31 days at most), to find the busiest or quietest.",
		s.searchObservers)
	addTool(s, "beacon_get_observer", "Get an observer",
		"Everything about one observer in a single call: area, reported status, radio settings, firmware and brokers, the latest packet it received, hours without any packet over the last 24h or 7d, and its own battery, noise floor and uptime. Start here for any question about an observer, such as how it is doing or why it seems down. latestPacket, activity and telemetry are each available, no_samples, unavailable (the read failed) or, for activity, unknown (records are missing, so silence cannot be told).",
		s.getObserver)
	addTool(s, "beacon_get_observer_history", "Observer history",
		"One observer over time. kind=activity: how many packets it heard, in buckets; use it to spot outages or compare busy and quiet periods. kind=telemetry: its own battery, uptime, airtime and noise floor, with the low, high and latest value over the whole period. Telemetry comes from the device and can be partial or stale.",
		s.getObserverHistory)
}

type observerFilters struct {
	areaInput
	Name   string `json:"name,omitempty" jsonschema:"Partial, case-insensitive display name."`
	Status string `json:"status,omitempty" enum:"online,offline" jsonschema:"Reported status."`
	Type   string `json:"type,omitempty" jsonschema:"Observer software type, e.g. meshcoretomqtt."`
	Broker string `json:"broker,omitempty" jsonschema:"MQTT broker name."`
	Scope  string `json:"scope,omitempty" jsonschema:"Transport scope, e.g. #bc."`
}

func (s *service) observersMatching(ctx context.Context, in observerFilters) (*query, error) {
	q, err := s.inArea(ctx, in.areaInput)
	if err != nil {
		return nil, err
	}
	q.name(in.Name)
	q.text("status", in.Status)
	q.text("type", in.Type)
	q.text("broker", in.Broker)
	q.text("scope", in.Scope)
	return q, nil
}

type searchObserversInput struct {
	observerFilters
	Traffic bool   `json:"traffic,omitempty" jsonschema:"Count what each observer reported in a time window. Takes sort, since and until."`
	Sort    string `json:"sort,omitempty" enum:"traffic,name" jsonschema:"With traffic: order. Default traffic."`
	sinceInput
	untilInput
	limitInput
	cursorInput
	detailInput
}

func (s *service) searchObservers(ctx context.Context, in searchObserversInput) (*envelope, error) {
	if !in.Traffic {
		if err := refuse("a search without traffic", option{"sort", in.Sort != ""}, option{"since", in.Since != ""}, option{"until", in.Until != ""}); err != nil {
			return nil, err
		}
	}
	q, err := s.observersMatching(ctx, in.observerFilters)
	if err != nil {
		return nil, err
	}
	if in.Traffic {
		return s.observersByTraffic(ctx, in, q)
	}
	if err := q.page(in.limit(), in.Cursor); err != nil {
		return nil, err
	}
	return s.list(ctx, "/observers", q, in.limit(), in.detailed(), "observer(s)")
}

func (s *service) observersByTraffic(ctx context.Context, in searchObserversInput, q *query) (*envelope, error) {
	q.text("sort", in.Sort)
	q.number("limit", in.limit())
	// The REST cursor is only valid with the window of the page it came from, so the cursor handed out
	// carries the window with it.
	var err error
	if in.Cursor != "" {
		err = q.directoryPage(in.Cursor)
	} else {
		err = q.window(in.Since, in.Until, 0, false)
	}
	if err != nil {
		return nil, err
	}
	raw, err := s.get(ctx, "/observers/directory", q.params)
	if err != nil {
		return nil, err
	}
	sh, err := shape(raw, in.detailed())
	if err != nil {
		return nil, err
	}
	items, page, _ := splitPage(sh.value)
	if page != nil && page.HasMore {
		page.NextCursor = directoryCursor(raw)
		page.HasMore = page.NextCursor != ""
	}
	for k, v := range keep(sh.object(), "windowStart", "windowEnd", "coverage") {
		q.scope[k] = v
	}
	env := &envelope{Data: items, Page: page, Scope: q.scope, Notes: []string{untrustedNote},
		Summary: strconv.Itoa(count(items)) + " observer(s) with their traffic in the window."}
	if in.Cursor != "" && in.Since+in.Until != "" {
		env.Notes = append(env.Notes, pinnedNote)
	}
	return env, nil
}

// directoryCursor packs the next cursor with the exact window it belongs to.
func directoryCursor(raw json.RawMessage) string {
	var p struct {
		NextCursor  int64 `json:"nextCursor"`
		WindowStart int64 `json:"windowStart"`
		WindowEnd   int64 `json:"windowEnd"`
	}
	if json.Unmarshal(raw, &p) != nil || p.NextCursor <= 0 || p.WindowStart <= 0 || p.WindowEnd <= 0 {
		return ""
	}
	return encodeCursor("dir", strconv.FormatInt(p.NextCursor, 10)+","+strconv.FormatInt(p.WindowStart, 10)+","+strconv.FormatInt(p.WindowEnd, 10))
}

func (q *query) directoryPage(cursor string) error {
	key, value, ok := decodeCursor(cursor)
	parts := strings.Split(value, ",")
	if !ok || key != "dir" || len(parts) != 3 {
		return errCursor()
	}
	for i, param := range []string{"cursor", "since", "until"} {
		if n, err := strconv.ParseInt(parts[i], 10, 64); err != nil || n <= 0 {
			return errCursor()
		}
		q.params.Set(param, parts[i])
	}
	return nil
}

type getObserverInput struct {
	observerInput
	Range string `json:"range,omitempty" enum:"24h,168h" jsonschema:"Window for activity. Default 24h."`
	detailInput
}

const maxGaps = 24

func (s *service) getObserver(ctx context.Context, in getObserverInput) (*envelope, error) {
	e, err := s.observer(ctx, in.observerInput)
	if err != nil {
		return nil, err
	}
	details, err := s.fetch(ctx, e.path(""), nil, in.detailed())
	if err != nil {
		return nil, err
	}
	observer := details.object()
	if name, _ := observer["displayName"].(string); name != "" {
		e.Name = name
	}
	data := map[string]any{}

	var act api.ObserverActivity
	if err := s.read(ctx, e.path("/activity"), url.Values{"range": {cmp.Or(in.Range, "24h")}, "interval": {"1h"}}, &act); err != nil {
		data["latestPacket"], data["activity"] = lost(err), lost(err)
	} else {
		var heard int64
		for _, p := range act.Points {
			heard += p.Observations
		}
		var latest *int64
		if act.Summary != nil {
			latest = act.Summary.LatestRecordedAt
		}
		if act.RolledUntil == nil && act.RawFrom != nil {
			act.RolledUntil = &act.WindowStart // nothing was ever rolled up, so nothing before the raw rows is known
		}
		gaps, unknown := hearingGaps(act)
		found := map[string]any{"observations": heard, "gaps": gaps[:min(len(gaps), maxGaps)], "gapCount": len(gaps),
			"since": act.WindowStart, "until": act.WindowEnd}
		if unknown > 0 {
			found["unknownHours"] = unknown
		}
		data["latestPacket"] = part(latest != nil, map[string]any{"receivedAt": isoOrNil(latest)})
		activity := part(heard > 0, found)
		if heard == 0 && unknown > 0 {
			activity["status"] = "unknown"
		}
		data["activity"] = activity
	}

	var tel api.ObserverTelemetry
	if err := s.read(ctx, e.path("/telemetry"), url.Values{"range": {"24h"}}, &tel); err != nil {
		data["telemetry"] = lost(err)
	} else {
		data["telemetry"] = part(len(tel.Points) > 0, map[string]any{"range": "24h", "samples": len(tel.Points), "statistics": telemetryStats(tel)})
	}
	sh, err := shapeValue(data, in.detailed())
	if err != nil {
		return nil, err
	}
	answer := sh.object()
	answer["observer"] = observer
	return &envelope{Data: answer, Scope: e.query().scope, Notes: []string{untrustedNote},
		Summary: "Observer " + e.label() + ". status is what it last reported, not a live check. A gap is a whole hour with no packet: an outage, or a quiet mesh. At most " +
			strconv.Itoa(maxGaps) + " gaps are listed."}, nil
}

type observerHistoryInput struct {
	observerInput
	Kind     string `json:"kind" enum:"activity,telemetry" jsonschema:"What to show over time."`
	Range    string `json:"range,omitempty" jsonschema:"Trailing window up to 720h, e.g. 24h (default). activity: at most 48h when interval is under 1h."`
	Interval string `json:"interval,omitempty" enum:"5m,15m,1h,6h,24h" jsonschema:"activity: bucket size, default 15m. telemetry: 1h (default) gives the stored snapshots, which are not evenly spaced; 6h and 24h averages."`
	Until    string `json:"until,omitempty" jsonschema:"activity: window end, a date or ISO 8601 time. Default now."`
	detailInput
}

func (observerHistoryInput) smaller() string { return "a shorter range or a longer interval" }

func (s *service) getObserverHistory(ctx context.Context, in observerHistoryInput) (*envelope, error) {
	if in.Kind == "activity" {
		return s.observerActivityHistory(ctx, in)
	}
	if err := refuse("kind telemetry", option{"until", in.Until != ""}, option{"interval " + in.Interval, in.Interval == "5m" || in.Interval == "15m"}); err != nil {
		return nil, err
	}
	return s.observerTelemetryHistory(ctx, in)
}

func (s *service) observerActivityHistory(ctx context.Context, in observerHistoryInput) (*envelope, error) {
	e, err := s.observer(ctx, in.observerInput)
	if err != nil {
		return nil, err
	}
	q := e.query()
	q.text("range", in.Range)
	q.text("interval", in.Interval)
	if err := q.window("", in.Until, 0, false); err != nil {
		return nil, err
	}
	raw, err := s.get(ctx, e.path("/activity"), q.params)
	if err != nil {
		return nil, err
	}
	var act api.ObserverActivity
	if err := decode(raw, &act); err != nil {
		return nil, err
	}
	sh, err := shape(raw, in.detailed())
	if err != nil {
		return nil, err
	}
	// Buckets are whole, so the window can start later and end earlier than asked.
	q.scope["range"] = act.Range
	window := span{act.WindowStart, act.WindowEnd}
	q.covered(window)
	env := &envelope{Data: map[string]any{"activity": sh.value}, Scope: q.scope, Notes: sh.notes(), Summary: "Heard-activity history."}
	unknownIn(window, act.RolledUntil, act.RawFrom).flag(env)
	return env, nil
}

// maxTelemetryPoints is how many of an observer's snapshots one answer lists; there can be thousands.
const maxTelemetryPoints = 200

// observerTelemetryHistory lists an observer's own readings. The statistics cover every point of the period; the
// list may hold only the newest.
func (s *service) observerTelemetryHistory(ctx context.Context, in observerHistoryInput) (*envelope, error) {
	e, err := s.observer(ctx, in.observerInput)
	if err != nil {
		return nil, err
	}
	q := e.query()
	q.text("range", in.Range)
	q.text("interval", in.Interval)
	var tel api.ObserverTelemetry
	if err := s.read(ctx, e.path("/telemetry"), q.params, &tel); err != nil {
		return nil, err
	}
	slices.SortStableFunc(tel.Points, func(a, b api.ObserverTelemetryPoint) int { return cmp.Compare(a.T, b.T) })
	total := len(tel.Points)
	data := map[string]any{"sampling": "raw", "points": tel.Points[max(0, total-maxTelemetryPoints):], "statistics": telemetryStats(tel)}
	what := "stored snapshot(s)"
	if in.Interval != "" && in.Interval != "1h" {
		data["sampling"], data["interval"] = "bucketed", in.Interval
		what = "block average(s); statistics are over those averages"
	}
	sh, err := shapeValue(data, in.detailed())
	if err != nil {
		return nil, err
	}
	q.scope["range"] = tel.Range
	env := &envelope{Data: map[string]any{"telemetry": sh.value}, Scope: q.scope, Summary: strconv.Itoa(total) + " " + what + "."}
	if total > maxTelemetryPoints {
		env.Page = &pageInfo{Truncated: true, Total: &total, Returned: new(maxTelemetryPoints)}
		env.Notes = append(env.Notes, "points holds only the newest "+strconv.Itoa(maxTelemetryPoints)+"; statistics cover all "+strconv.Itoa(total)+". Use a shorter range or a longer interval for the rest.")
	}
	return env, nil
}

// fieldStat sums up one telemetry field over every point of a period.
type fieldStat struct {
	SampleCount int     `json:"sampleCount"`
	Min         float64 `json:"min"`
	Max         float64 `json:"max"`
	Latest      float64 `json:"latest"`
	LatestAt    int64   `json:"latestAt"` // epoch ms
}

// telemetryStats sums up the battery, noise floor and uptime of a period. A field no point carries is left out.
func telemetryStats(t api.ObserverTelemetry) map[string]*fieldStat {
	out := map[string]*fieldStat{}
	add := func(name string, at int64, v float64) {
		st := out[name]
		if st == nil {
			st = &fieldStat{Min: v, Max: v}
			out[name] = st
		}
		st.SampleCount++
		st.Min, st.Max = min(st.Min, v), max(st.Max, v)
		if at >= st.LatestAt {
			st.Latest, st.LatestAt = v, at
		}
	}
	for _, p := range t.Points {
		if p.BatteryMV != nil {
			add("batteryMv", p.T, float64(*p.BatteryMV))
		}
		if p.NoiseFloorDB != nil {
			add("noiseFloorDb", p.T, float64(*p.NoiseFloorDB))
		}
		if p.UptimeSeconds != nil {
			add("uptimeSeconds", p.T, float64(*p.UptimeSeconds))
		}
	}
	return out
}

// gap is a stretch of whole hours in which an observer reported nothing.
type gap struct {
	Since int64 `json:"since"` // epoch ms
	Until int64 `json:"until"` // epoch ms
	Hours int   `json:"hours"`
}

// hearingGaps finds the silent whole hours of an hourly activity answer. Hours the server holds no records for are
// counted as unknown, not silent, and the last hour is left out while it may still be filling.
func hearingGaps(a api.ObserverActivity) (gaps []gap, unknownHours int) {
	heard := map[int64]bool{}
	for _, p := range a.Points {
		heard[p.T] = p.Observations > 0
	}
	hour := time.Hour.Milliseconds()
	gaps = []gap{}
	for t := a.WindowStart; t+hour <= a.WindowEnd; t += hour {
		switch last := len(gaps) - 1; {
		case heard[t]:
		case a.RolledUntil != nil && a.RawFrom != nil && t >= *a.RolledUntil && t < *a.RawFrom:
			unknownHours++
		case last >= 0 && gaps[last].Until == t:
			gaps[last].Until += hour
			gaps[last].Hours++
		default:
			gaps = append(gaps, gap{Since: t, Until: t + hour, Hours: 1})
		}
	}
	return gaps, unknownHours
}
