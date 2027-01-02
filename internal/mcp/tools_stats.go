// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"net/url"
	"time"

	"github.com/MeshCore-Beacon/beacon-server/internal/api"
)

func (s *service) addStatsTools() {
	addTool(s, "beacon_get_network_overview", "Network overview",
		"A snapshot of an area over a fixed window of 24 hours, some of which can be missing (quality says which): packets, observations, active observers and payload types, plus an inventory of its node types. Use it for \"how busy is the mesh\" or \"what is on the network\" questions.",
		s.getNetworkOverview)
	addTool(s, "beacon_get_rankings", "Rankings",
		"Top lists for an area: most-heard nodes, busiest observers, most active chat senders, top advertisers, or repeaters with the worst clock drift.",
		s.getRankings)
	addTool(s, "beacon_get_network_stats", "Network statistics",
		"One kind of statistic for an area. Over time: series (packets and observations per hour, for trends; about 90 days back) and hourly_observations (per IATA code). Reception: signal (SNR and RSSI) and paths (hop counts and path hash widths). Counts: payload_types, scopes, and the inventories node_types and radio_presets, which have no window. Without since and until, payload_types is read for the window of beacon_get_network_overview; quality.payloadTypes sets its sum against the total.",
		s.getNetworkStats)
}

const packetCountingNote = "Packets are distinct within each hour, so one heard in two hours counts twice. Observations count every hearing."

// hours says how much of a window of whole hours the numbers cover.
type hours struct {
	span
	missing  []int64
	revision int64
	earliest *int64 // the first complete hour the server holds, where the read tells
	lost     *span  // the beginning of the window asked for, where the server no longer keeps it
}

func overviewHours(o api.StatsOverview) hours {
	return hours{span: span{o.Since, o.Until}, missing: o.MissingHours, revision: o.Revision}
}

// seriesHours sets a series against the window asked for. The server rounds both ends down to the hour and then moves
// the start to the oldest hour it keeps.
func seriesHours(s api.StatsSeries, asked span) hours {
	h := hours{span: span{s.Since, s.Until}, missing: s.MissingHours(), revision: s.Revision, earliest: s.EarliestComplete}
	if whole := wholeHoursOf(asked); whole.since < h.since {
		h.lost = &span{whole.since, h.since}
	}
	return h
}

func (h hours) expected() int { return int((h.until - h.since) / time.Hour.Milliseconds()) }

func (h hours) complete() int { return h.expected() - len(h.missing) }

// Coverage is how much of the window asked for the numbers are about, and the reasons there can be for none.
const (
	coverageComplete = "complete"
	coveragePartial  = "partial"
	coverageNone     = "none"
	coverageUnknown  = "unknown" // the source does not say

	clippedByRetention = "clipped_by_retention" // a reason for partial: the window starts before the oldest hour kept

	noCompleteHours = "no_complete_hours"
	emptyInterval   = "empty_interval"   // no whole hour lies between since and until
	beforeRetention = "before_retention" // the window ends before the oldest hour kept
)

func (h hours) coverage() string {
	switch {
	case h.complete() <= 0:
		return coverageNone
	case len(h.missing) > 0 || h.lost != nil:
		return coveragePartial
	}
	return coverageComplete
}

func (h hours) measured() measured {
	return measured{span: h.span, unknown: h.missing, none: h.coverage() == coverageNone}
}

func (h hours) quality() map[string]any {
	missing := make([]string, len(h.missing))
	for i, t := range h.missing {
		missing[i] = isoTime(t)
	}
	out := map[string]any{
		"coverage": h.coverage(), "expectedHours": h.expected(), "completeHours": h.complete(), "missingHours": missing,
		"revision": h.revision, "packetCounting": "distinct_per_hour",
	}
	if h.coverage() == coverageNone {
		out["reason"] = noCompleteHours
	} else if h.lost != nil {
		out["reason"] = clippedByRetention
	}
	h.lost.describe(out)
	return out
}

// nothingCounted adds why a window asked for holds no finished hour, and one to ask for instead when it is known.
func (h hours) nothingCounted(env *envelope, asked span) {
	if h.coverage() != coverageNone {
		return
	}
	const hour = int64(time.Hour / time.Millisecond)
	const day = 24 * hour
	reason, why := noCompleteHours, "No hour in this window has finished statistics"
	from := wholeHoursOf(asked).since
	try := &span{from - day, from}
	old := h.earliest != nil && asked.until <= *h.earliest
	switch {
	case h.expected() == 0 && h.lost != nil:
		reason, why, old = beforeRetention, "The window ends before the oldest statistics kept", true
	case h.expected() == 0:
		reason, why = emptyInterval, "These statistics are per whole UTC hour, and none lies between since and until"
		// An hour is finished about two hours after it ends. Before that, widening to it would not help.
		if from+3*hour <= time.Now().UnixMilli() {
			try = &span{from, from + hour}
		}
	}
	switch {
	case old && h.earliest != nil:
		try = &span{*h.earliest, *h.earliest + day}
	case old, reason == noCompleteHours && h.earliest == nil, try.since < 0:
		try = nil // no other window is known to be better
	}
	if env.Quality == nil {
		env.Quality = map[string]any{"coverage": coverageNone}
	}
	env.Quality["reason"] = reason
	note := why + ", so nothing was counted. That does not mean zero traffic."
	if try != nil {
		env.Quality["tryInstead"] = try.arguments()
		note += " quality.tryInstead holds a since and until that may have something."
		if try.since > from || try.until < asked.until {
			note += " That is another period: it says nothing about the one asked for."
		}
	}
	env.Notes = append(env.Notes, note)
}

func (h hours) String() string {
	if h.lost != nil {
		rest := h
		rest.lost = nil
		if h.expected() == 0 {
			return notKept(h.lost)
		}
		return fmt.Sprintf("Only %s to %s could be measured. Of that: %s %s", isoTime(h.since), isoTime(h.until), rest, notKept(h.lost))
	}
	switch {
	case h.expected() == 0:
		return "The window holds no whole hour, so nothing was counted."
	case len(h.missing) == 0:
		return fmt.Sprintf("All %d hours are complete.", h.expected())
	case h.complete() == 0:
		return fmt.Sprintf("None of the %d hours is complete, so the totals are unknown, not zero.", h.expected())
	}
	return fmt.Sprintf("%d of %d hours are complete; the rest are left out, not quiet.", h.complete(), h.expected())
}

// overviewData is an overview without what scope and quality already say. Totals over no hours at all are left out:
// the zeros there are not counts.
func overviewData(o api.StatsOverview) map[string]any {
	if overviewHours(o).coverage() == coverageNone {
		return map[string]any{}
	}
	return overviewTotals(o)
}

func overviewTotals(o api.StatsOverview) map[string]any {
	return map[string]any{"totalPackets": o.TotalPackets, "totalObservations": o.TotalObservations,
		"activeObservers": o.ActiveObservers, "activeIatas": o.ActiveIATAs}
}

// payloadTypes reads the payload types heard in the whole hours [since, until), and their sum.
func (s *service) payloadTypes(ctx context.Context, area url.Values, since, until int64) (items []api.PayloadBreakdownItem, sum int64, err error) {
	if since >= until {
		return nil, 0, nil
	}
	q := &query{params: maps.Clone(area), scope: map[string]any{}}
	q.between(&since, &until)
	err = s.read(ctx, "/stats/payload-breakdown", q.params, &items)
	for _, item := range items {
		sum += item.Count
	}
	return items, sum, err
}

// payloadQuality sets the sum of the payload types, all of them, against the total counted for the same window. The
// split does not say which hours it holds, so equal sums are no proof that the hours are. An unknown total is left out.
func payloadQuality(env *envelope, h hours, sum, total int64) {
	split := map[string]any{"observations": sum, "hoursCovered": "not_reported"}
	env.Quality = h.quality()
	if h.coverage() == coverageNone {
		if sum > 0 { // the split can hold hours the total does not
			env.Quality["payloadTypes"] = split
		}
		return
	}
	env.Quality["payloadTypes"] = split
	split["totalObservations"], split["matchesTotal"] = total, sum == total
	if sum != total {
		env.Notes = append(env.Notes, fmt.Sprintf("The payload types add up to %d observations, but the total for the window is %d. Why they differ is not known here.", sum, total))
	}
}

// overviewAndPayload reads the overview and the payload types for its window.
func (s *service) overviewAndPayload(ctx context.Context, area url.Values) (o api.StatsOverview, items []api.PayloadBreakdownItem, sum int64, err error) {
	if err = s.read(ctx, "/stats/overview", area, &o); err != nil {
		return
	}
	if items, sum, err = s.payloadTypes(ctx, area, o.Since, o.Until); err != nil || sum == o.TotalObservations {
		return
	}
	// A rollup may have landed between the two reads. Look once more, and read the split again only if one did.
	first := o
	o = api.StatsOverview{}
	if err = s.read(ctx, "/stats/overview", area, &o); err == nil && (o.Revision != first.Revision || o.Since != first.Since) {
		items, sum, err = s.payloadTypes(ctx, area, o.Since, o.Until)
	}
	return
}

type areaDetailInput struct {
	areaInput
	detailInput
}

func (s *service) getNetworkOverview(ctx context.Context, in areaDetailInput) (*envelope, error) {
	q, err := s.inArea(ctx, in.areaInput)
	if err != nil {
		return nil, err
	}
	nodeTypes, err := s.fetch(ctx, "/stats/node-types", q.params, in.detailed())
	if err != nil {
		return nil, err
	}
	o, items, sum, err := s.overviewAndPayload(ctx, q.params)
	if err != nil {
		return nil, err
	}
	split, err := shapeValue(items, in.detailed())
	if err != nil {
		return nil, err
	}
	h := overviewHours(o)
	q.covered(h.span)
	data := map[string]any{"overview": overviewData(o), "nodeTypes": nodeTypes.value}
	if h.coverage() != coverageNone || sum > 0 {
		data["payloadTypes"] = split.value
	}
	env := &envelope{Scope: q.scope, Data: data,
		Summary: h.String() + " " + packetCountingNote + " nodeTypes is an inventory of known nodes, not of this window."}
	payloadQuality(env, h, sum, o.TotalObservations)
	if h.coverage() == coverageNone {
		env.Notes = append(env.Notes, "For hours that are complete, call beacon_get_network_stats with kind series and since 7d.")
	}
	return env, nil
}

type rankingsInput struct {
	areaInput
	Metric string `json:"metric" enum:"nodes,observers,talkers,advertisers_flood,advertisers_direct,clock_drift" jsonschema:"nodes: by advert hearings (default last 7d). observers: by observations (24h). talkers: by decrypted channel messages (24h). advertisers_flood / advertisers_direct: by advert packets sent (24h). clock_drift: repeaters and room servers whose clock is off, worst first."`
	sinceInput
	limitInput
	detailInput
}

func (s *service) getRankings(ctx context.Context, in rankingsInput) (*envelope, error) {
	ranking := map[string]struct {
		path, sort string
		window     time.Duration // zero takes none
	}{
		"nodes":              {"/stats/top-nodes", "", 7 * 24 * time.Hour},
		"observers":          {"/stats/top-observers", "", 24 * time.Hour},
		"talkers":            {"/stats/top-talkers", "", 24 * time.Hour},
		"advertisers_flood":  {"/stats/top-advertisers", "flood", 24 * time.Hour},
		"advertisers_direct": {"/stats/top-advertisers", "direct", 24 * time.Hour},
		"clock_drift":        {"/stats/clock-drift", "", 0},
	}[in.Metric]
	if ranking.window == 0 {
		if err := refuse("metric "+in.Metric, option{"since", in.Since != ""}); err != nil {
			return nil, err
		}
	}
	q, err := s.inArea(ctx, in.areaInput)
	if err != nil {
		return nil, err
	}
	q.scope["metric"] = in.Metric
	q.number("limit", in.limit())
	q.text("sort", ranking.sort)
	if ranking.window > 0 {
		if err := q.wholeHours(in.Since, ranking.window); err != nil {
			return nil, err
		}
	}
	// The server keeps the usual rankings ready by their limit, so this asks for exactly that many rows.
	env, err := s.list(ctx, ranking.path, q, in.limit(), in.detailed(), "row(s)")
	if err == nil && env.Page == nil && count(env.Data) == in.limit() {
		env.Summary += "; the ranking stops at the limit, so there may be more"
	}
	return env, err
}

type networkStatsInput struct {
	Kind string `json:"kind" enum:"series,hourly_observations,signal,paths,payload_types,scopes,node_types,radio_presets" jsonschema:"Which statistic."`
	areaInput
	Since string `json:"since,omitempty" jsonschema:"Window start: an age (24h, 7d), a date or ISO 8601 time. Default 24h ago; 7d for scopes and hourly_observations."`
	Until string `json:"until,omitempty" jsonschema:"Window end, likewise. Default now. For series, signal, paths and payload_types."`
	Limit int    `json:"limit,omitempty" min:"1" max:"50" jsonschema:"Rows, for the counts and hourly_observations. Default 50."`
	detailInput
}

func (in networkStatsInput) smaller() string {
	switch in.Kind {
	case "series", "signal", "paths":
		return "a shorter window with since and until"
	case "node_types", "radio_presets":
		return "a lower limit"
	}
	return "a later since or a lower limit"
}

func (s *service) getNetworkStats(ctx context.Context, in networkStatsInput) (*envelope, error) {
	use := "kind " + in.Kind
	since, until, limit := option{"since", in.Since != ""}, option{"until", in.Until != ""}, option{"limit", in.Limit != 0}
	var err error
	switch in.Kind {
	case "series", "signal", "paths":
		err = refuse(use, limit)
	case "scopes", "hourly_observations":
		err = refuse(use, until)
	case "node_types", "radio_presets":
		err = refuse(use, since, until)
	}
	if err != nil {
		return nil, err
	}
	q, err := s.inArea(ctx, in.areaInput)
	if err != nil {
		return nil, err
	}
	q.scope["kind"] = in.Kind
	path := map[string]string{"scopes": "/stats/scopes", "hourly_observations": "/stats/observations",
		"node_types": "/stats/node-types", "radio_presets": "/stats/radio-presets"}[in.Kind]
	switch in.Kind {
	case "series":
		return s.statsSeries(ctx, in, q)
	case "signal", "paths":
		return s.receptionStats(ctx, in, q)
	case "payload_types":
		return s.payloadBreakdown(ctx, in, q)
	case "scopes", "hourly_observations":
		if err := q.wholeHours(in.Since, 7*24*time.Hour); err != nil {
			return nil, err
		}
	}
	return s.list(ctx, path, q, cmp.Or(in.Limit, maxLimit), in.detailed(), "row(s)")
}

func (s *service) statsSeries(ctx context.Context, in networkStatsInput, q *query) (*envelope, error) {
	if err := q.window(in.Since, in.Until, 24*time.Hour, true); err != nil {
		return nil, err
	}
	var series api.StatsSeries
	if err := s.read(ctx, "/stats/series", q.params, &series); err != nil {
		return nil, err
	}
	sh, err := shapeValue(series, in.detailed())
	if err != nil {
		return nil, err
	}
	asked := q.asked()
	h := seriesHours(series, asked)
	if h.coverage() == coverageNone {
		delete(sh.object(), "summary") // its zeros are not counts
	}
	q.covered(h.span)
	env := &envelope{Data: sh.value, Scope: q.scope, Quality: h.quality(), Summary: "Hourly activity. " + h.String() + " " + packetCountingNote, inParts: &parts{h.span, h.lost}}
	h.nothingCounted(env, asked)
	return env, nil
}

func (s *service) receptionStats(ctx context.Context, in networkStatsInput, q *query) (*envelope, error) {
	if err := q.window(in.Since, in.Until, 24*time.Hour, true); err != nil {
		return nil, err
	}
	raw, err := s.get(ctx, "/stats/"+in.Kind, q.params)
	if err != nil {
		return nil, err
	}
	var window struct {
		Since  int64 `json:"since"`
		Until  int64 `json:"until"`
		Hourly []struct {
			Hour int64 `json:"hour"`
		} `json:"hourly"`
	}
	if err := decode(raw, &window); err != nil {
		return nil, err
	}
	sh, err := shape(raw, in.detailed())
	if err != nil {
		return nil, err
	}
	h, asked := hours{span: span{window.Since, window.Until}}, q.asked()
	q.covered(h.span)
	env := &envelope{Data: sh.value, Scope: q.scope, Notes: sh.notes(), Summary: "Reception statistics (" + in.Kind + ").", inParts: &parts{span: h.span}}
	if h.expected() == 0 {
		env.Data, env.Summary = nil, env.Summary+" "+h.String()
		h.nothingCounted(env, asked)
		return env, nil
	}
	returned := map[int64]bool{}
	for _, row := range window.Hourly {
		returned[row.Hour] = true
	}
	without := []string{}
	for hour := h.since; hour < h.until; hour += time.Hour.Milliseconds() {
		if !returned[hour] {
			without = append(without, isoTime(hour))
		}
	}
	// The read leaves out an hour it holds nothing for, and does not say which hours it has finished.
	env.Quality = map[string]any{"coverage": coverageUnknown, "expectedHours": h.expected(), "returnedHours": h.expected() - len(without), "hoursWithoutRows": without}
	env.Summary += fmt.Sprintf(" %d of %d hours have a row.", h.expected()-len(without), h.expected())
	if len(without) > 0 {
		env.Notes = append(env.Notes, "The source has no row for the hours in quality.hoursWithoutRows and does not say why. They are neither confirmed silence nor an outage, and the counts are only of the hours with a row.")
	}
	return env, nil
}

// payloadBreakdown splits observations by payload type over a window whose coverage is known: the overview's,
// or the one asked for.
func (s *service) payloadBreakdown(ctx context.Context, in networkStatsInput, q *query) (*envelope, error) {
	area := maps.Clone(q.params)
	var h hours
	var items []api.PayloadBreakdownItem
	var sum, total int64
	var asked span
	var err error
	if in.Since+in.Until == "" {
		var o api.StatsOverview
		if o, items, sum, err = s.overviewAndPayload(ctx, area); err != nil {
			return nil, err
		}
		h, total = overviewHours(o), o.TotalObservations
		asked = h.span
	} else {
		if err := q.window(in.Since, in.Until, 24*time.Hour, true); err != nil {
			return nil, err
		}
		var series api.StatsSeries
		if err := s.read(ctx, "/stats/series", q.params, &series); err != nil {
			return nil, err
		}
		asked = q.asked()
		h, total = seriesHours(series, asked), series.Summary.Observations
		if items, sum, err = s.payloadTypes(ctx, area, h.since, h.until); err != nil {
			return nil, err
		}
	}
	sh, err := shapeValue(items, in.detailed())
	if err != nil {
		return nil, err
	}
	q.covered(h.span)
	env := listed(sh, q.scope, cmp.Or(in.Limit, maxLimit), "payload type(s), by observations")
	payloadQuality(env, h, sum, total)
	env.Summary += ". For the window's total: " + h.String()
	if h.coverage() == coverageNone && sum == 0 {
		env.Data, env.Page, env.Summary = nil, nil, "Payload types. "+h.String()
	}
	h.nothingCounted(env, asked)
	return env, nil
}
