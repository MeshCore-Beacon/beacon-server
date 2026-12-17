// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/url"
	"strings"
	"time"
)

// areaCatalogue avoids repeatedly charging the same reference lookup while
// resolving both sides of a comparison or expanding a region. It is not a
// global cache and never outlives the call.
func (s *service) areaCatalogue(ctx context.Context, path string) (json.RawMessage, error) {
	b := budgetFrom(ctx)
	if b == nil {
		return s.get(ctx, path, nil)
	}
	b.mu.Lock()
	raw, ok := b.catalogues[path]
	b.mu.Unlock()
	if ok {
		return raw, nil
	}
	raw, err := s.get(ctx, path, nil)
	if err != nil {
		return nil, err
	}
	b.mu.Lock()
	if b.catalogues == nil {
		b.catalogues = make(map[string]json.RawMessage)
	}
	b.catalogues[path] = raw
	b.mu.Unlock()
	return raw, nil
}

// validateAreaQuery uses the deployment's own catalogue, not a global airport
// register. A configured area can legitimately have no observations.
func (s *service) validateAreaQuery(ctx context.Context, q url.Values) error {
	key := "iatas"
	if q.Get(key) == "" {
		key = "iata"
	}
	if codes := q.Get(key); codes != "" {
		if err := s.validateAreaCodes(ctx, codes, false); err != nil {
			return err
		}
		// Some REST endpoints match the legacy singular IATA exactly. Forward
		// the same spelling that was validated instead of a misleading empty result.
		q.Set(key, strings.Join(canonicalAreaSet(strings.Split(codes, ",")), ","))
	}
	if regionID := q.Get("regionId"); regionID != "" {
		// Match REST precedence: regionId wins over slug.
		raw, err := s.areaCatalogue(ctx, "/regions")
		if err != nil {
			return err
		}
		var rows []struct {
			ID json.Number `json:"id"`
		}
		if err := json.Unmarshal(raw, &rows); err != nil {
			return err
		}
		for _, row := range rows {
			if row.ID.String() == regionID {
				return nil
			}
		}
		return &callError{Code: codeNotFound, Reason: "UNKNOWN_AREA", Message: "No region matches ID " + quote(regionID) + ". Use beacon_list_areas."}
	}
	if region := q.Get("region"); region != "" {
		raw, err := s.areaCatalogue(ctx, "/regions")
		if err != nil {
			return err
		}
		var rows []struct {
			Slug  string   `json:"slug"`
			IATAs []string `json:"iatas"`
		}
		if err := json.Unmarshal(raw, &rows); err != nil {
			return err
		}
		for _, row := range rows {
			if strings.EqualFold(row.Slug, region) {
				q.Set("region", row.Slug)
				return checkRegionContinuation(ctx, row.IATAs)
			}
		}
		return &callError{Code: codeNotFound, Reason: "UNKNOWN_AREA", Message: "No region matches " + quote(region) + ". Use beacon_list_areas."}
	}
	return nil
}

func (s *service) validateAreaCodes(ctx context.Context, codes string, position bool) error {
	raw, err := s.areaCatalogue(ctx, "/iatas")
	if err != nil {
		return err
	}
	var rows []struct {
		IATA string   `json:"iata"`
		Lat  *float64 `json:"lat"`
		Lon  *float64 `json:"lon"`
	}
	if err := json.Unmarshal(raw, &rows); err != nil {
		return err
	}
	for _, code := range strings.Split(codes, ",") {
		code = strings.ToUpper(strings.TrimSpace(code))
		if !iataCode.MatchString(code) {
			return errInvalid("%q is not an IATA code. Use beacon_list_areas.", code)
		}
		found := false
		for _, row := range rows {
			if row.IATA != code {
				continue
			}
			found = true
			if position && (row.Lat == nil || row.Lon == nil || math.IsNaN(*row.Lat) || math.IsNaN(*row.Lon) || *row.Lat < -90 || *row.Lat > 90 || *row.Lon < -180 || *row.Lon > 180) {
				return &callError{Code: codeInvalidArgument, Reason: "AREA_POSITION_MISSING", Message: fmt.Sprintf("Area %q has no position on record.", code)}
			}
			break
		}
		if !found {
			return &callError{Code: codeNotFound, Reason: "UNKNOWN_AREA", Message: "No area matches " + quote(code) + ". Use beacon_list_areas."}
		}
	}
	return nil
}

func (s *service) validateAreaSides(ctx context.Context, a, b string, position bool) error {
	left := map[string]bool{}
	for _, code := range strings.Split(a, ",") {
		left[strings.ToUpper(strings.TrimSpace(code))] = true
	}
	for _, code := range strings.Split(b, ",") {
		code = strings.ToUpper(strings.TrimSpace(code))
		if left[code] {
			return errInvalid("The two sides must be disjoint; %q occurs on both.", code)
		}
	}
	return s.validateAreaCodes(ctx, a+","+b, position)
}

// backfillResult preserves the existing REST observation rows without
// pretending they carry observation IDs. The upstream endpoint does not expose
// the row ID, so a client cannot advance a reliable checkpoint from this list.
func backfillResult(raw json.RawMessage, a *searchPacketsInput, scope map[string]any) (*envelope, error) {
	sh, err := shape(raw, detailed(a.Detail, ""))
	if err != nil {
		return nil, err
	}
	rows, ok := sh.value.([]any)
	if !ok {
		return nil, &callError{Code: codeInternal, Message: "Backfill returned an unexpected result."}
	}
	more := len(rows) > valueOr(a.Limit, defaultLimit)
	if more {
		rows = rows[:valueOr(a.Limit, defaultLimit)]
	}
	n := len(rows)
	scope["continuationAvailable"] = false
	scope["additionalRowsExist"] = more
	scope["mode"] = "single_batch_observation_backfill"
	scope["requestedLimit"] = valueOr(a.Limit, defaultLimit)
	scope["effectiveUpstreamLimit"] = valueOr(a.Limit, defaultLimit) + 1
	env := &envelope{
		Data: rows, Scope: scope,
		Page:    &pageInfo{Truncated: more, ReturnedCount: &n},
		Summary: fmt.Sprintf("%d observation row(s) in one non-pageable batch; packet hashes may repeat.", n),
		Notes:   []string{"The existing REST backfill response does not expose observation IDs. No next checkpoint can be inferred from packet hashes or timestamps. hasMore indicates a usable continuation; truncated and additionalRowsExist indicate omitted rows. Use an externally obtained observation ID for another backfill call."},
	}
	env.Notes = sh.appendNotes(env.Notes)
	return env, nil
}

func addSeriesCoverage(env *envelope) {
	data, ok := env.Data.(map[string]any)
	if !ok {
		return
	}
	hours, ok := data["hours"].([]any)
	if !ok {
		return
	}
	complete, partial, missing := 0, 0, 0
	for _, v := range hours {
		row, _ := v.(map[string]any)
		switch row["status"] {
		case "complete":
			complete++
		case "partial":
			partial++
		default:
			missing++
		}
	}
	status := "complete"
	if len(hours) == 0 || missing == len(hours) {
		status = "missing"
	} else if partial+missing > 0 {
		status = "partial"
	}
	data["coverage"] = map[string]any{
		"status": status, "requestedHours": len(hours), "completeHours": complete,
		"partialHours": partial, "missingHours": missing,
		"countType":      "sum_of_hourly_distinct_hashes",
		"effectiveSince": data["since"], "effectiveUntil": data["until"],
	}
	addSignalAverages(data["summary"])
	if summary, ok := data["summary"].(map[string]any); ok {
		observerHours := float64(0)
		for _, v := range hours {
			row, _ := v.(map[string]any)
			if row["status"] == "complete" {
				values, _ := row["values"].(map[string]any)
				observerHours += jsonNum(values["activeObservers"])
			}
		}
		summary["observerHours"] = observerHours
		if observerHours > 0 {
			summary["observationsPerObserverHour"] = jsonNum(summary["observations"]) / observerHours
		} else {
			summary["observationsPerObserverHour"] = nil
		}
		if packets := jsonNum(summary["uniquePackets"]); packets > 0 {
			summary["observationsPerHourlyDistinctPacket"] = jsonNum(summary["observations"]) / packets
		} else {
			summary["observationsPerHourlyDistinctPacket"] = nil
		}
	}
	for _, hour := range hours {
		if row, ok := hour.(map[string]any); ok {
			addSignalAverages(row["values"])
		}
	}
	env.Summary = fmt.Sprintf("Hourly activity: %d complete, %d partial and %d missing hours. Missing hours are not zero-traffic hours. Packet counts sum hourly distinct hashes.", complete, partial, missing)
}

func addSignalAverages(v any) {
	row, ok := v.(map[string]any)
	if !ok {
		return
	}
	for _, prefix := range []string{"rssi", "snr"} {
		samples, has := row[prefix+"Samples"]
		if !has {
			continue
		}
		sum, sumOK := finiteNumber(row[prefix+"Sum"])
		n, samplesOK := finiteNumber(samples)
		if samplesOK && sumOK && n > 0 {
			row[prefix+"Avg"] = sum / n
		} else {
			row[prefix+"Avg"] = nil
		}
	}
}

// finiteNumber distinguishes absent and malformed metrics from real zero.
func finiteNumber(v any) (float64, bool) {
	n, ok := v.(json.Number)
	if !ok {
		return 0, false
	}
	f, err := n.Float64()
	return f, err == nil && !math.IsNaN(f) && !math.IsInf(f, 0)
}

// Overview is assembled from separate REST reads; expose inconsistencies
// instead of silently assuming the snapshots share an identical rollup boundary.
func addOverviewQuality(data map[string]any) {
	overview, ok := data["overview"].(map[string]any)
	if !ok {
		return
	}
	hours := int(jsonNum(overview["windowHours"]))
	coverage := "partial"
	if hours >= 24 {
		coverage = "complete"
	} else if hours == 0 {
		coverage = "no_complete_hours"
	}
	quality := map[string]any{
		"requestedHours": 24, "includedHours": hours, "status": coverage,
		"packetCountType":  "sum_of_hourly_distinct_hashes",
		"payloadCountType": "observations",
		"nodeAreaMatch":    "historically_heard",
		"coverageKind":     "temporal_rollup_not_radio_coverage",
		"overviewWindow":   map[string]any{"since": overview["since"], "until": overview["until"]},
		"payloadWindow":    map[string]any{"since": overview["since"], "until": nil, "endPolicy": "latest_available_rollups"},
		"windowAlignment":  "start_only",
		"nodeTypeWindow":   "historical_association_no_time_filter",
		"sharedSnapshot":   false,
	}
	if rows, ok := data["payloadTypes"].([]any); ok {
		total := float64(0)
		for _, v := range rows {
			row, _ := v.(map[string]any)
			total += jsonNum(row["count"])
		}
		quality["payloadObservationTotal"] = total
		if n, ok := finiteNumber(overview["totalObservations"]); ok {
			quality["payloadTotalMatchesOverview"] = total == n
			quality["payloadTotalComparison"] = "numeric_equality_only_not_snapshot_equivalence"
		}
	}
	if n := jsonNum(overview["totalPackets"]); n > 0 {
		quality["observationsPerHourlyDistinctPacket"] = jsonNum(overview["totalObservations"]) / n
	}
	data["quality"] = quality
}

// normalizeToolTimes keeps detailed and concise tool timestamps consistent
// without altering the raw REST operation contract or opaque cursors.
func normalizeToolTimes(key string, v any) any {
	switch x := v.(type) {
	case map[string]any:
		for k, child := range x {
			if k != "metadata" && k != "statusMetadata" && k != "parsedPayload" {
				x[k] = normalizeToolTimes(k, child)
			}
		}
	case []any:
		for i, child := range x {
			x[i] = normalizeToolTimes(key, child)
		}
	case []map[string]any:
		for _, child := range x {
			normalizeToolTimes(key, child)
		}
	case json.Number, float64:
		return normalizeTimeValue(key, v)
	}
	return v
}

// compactStatsSeries retains the original window summary. Calendar-day
// values are sums of complete hourly buckets, not distinct daily counts.
func compactStatsSeries(env *envelope, interval string, includeSeries *bool) error {
	data, ok := env.Data.(map[string]any)
	if !ok {
		return nil
	}
	hours, ok := data["hours"].([]any)
	if !ok {
		return nil
	}
	include, set := optionalBool(includeSeries)
	if set && !include {
		delete(data, "hours")
		data["seriesIncluded"] = false
		return nil
	}
	if interval != "24h" {
		data["interval"] = "1h"
		return nil
	}
	days := []any{}
	var day map[string]any
	var values map[string]any
	var current string
	var complete, missing, partial int
	finish := func() {
		if day == nil {
			return
		}
		day["completeHours"], day["missingHours"], day["partialHours"] = complete, missing, partial
		day["requestedHours"] = complete + missing + partial
		day["fullCalendarDay"] = complete+missing+partial == 24
		switch {
		case complete == 0 && partial == 0:
			day["status"] = "missing"
		case missing+partial > 0 || complete == 0:
			day["status"] = "partial"
		default:
			day["status"] = "complete"
		}
		if complete > 0 {
			for _, prefix := range []string{"snr", "rssi"} {
				n, _ := values[prefix+"Samples"].(float64)
				if n > 0 {
					sum, ok := values[prefix+"Sum"].(float64)
					if ok {
						values[prefix+"Avg"] = sum / n
					} else {
						values[prefix+"Avg"] = nil
					}
				} else {
					values[prefix+"Avg"] = nil
				}
			}
			day["values"] = values
		} else {
			day["values"] = nil
		}
		days = append(days, day)
	}
	var previous time.Time
	badHour := func() error {
		return &callError{Code: codeInternal, Message: "Statistics contain malformed, duplicate or out-of-order hourly buckets."}
	}
	for _, v := range hours {
		row, _ := v.(map[string]any)
		var t time.Time
		switch raw := row["hour"].(type) {
		case json.Number:
			ms, err := raw.Int64()
			if err != nil {
				return badHour()
			}
			t = time.UnixMilli(ms).UTC()
		case string:
			parsed, err := time.Parse(time.RFC3339Nano, raw)
			if err != nil {
				return badHour()
			}
			t = parsed.UTC()
		default:
			return badHour()
		}
		if !t.Equal(t.Truncate(time.Hour)) || !previous.IsZero() && !t.Equal(previous.Add(time.Hour)) {
			return badHour()
		}
		previous = t
		key := t.Format("2006-01-02")
		if key != current {
			finish()
			current = key
			day = map[string]any{"day": key}
			values = map[string]any{}
			complete, missing, partial = 0, 0, 0
		}
		switch row["status"] {
		case "complete":
			complete++
			hourValues, _ := row["values"].(map[string]any)
			for _, k := range []string{"observations", "uniquePackets", "scopedPackets", "snrSum", "snrSamples", "rssiSum", "rssiSamples"} {
				if n, ok := hourValues[k].(json.Number); ok {
					old, _ := values[k].(float64)
					values[k] = old + jsonNum(n)
				}
			}
			if n, ok := finiteNumber(hourValues["maxPathEntries"]); ok {
				old, exists := values["maxPathEntries"].(float64)
				if !exists || n > old {
					values["maxPathEntries"] = n
				}
			}
			if n, ok := hourValues["activeObservers"].(json.Number); ok {
				old, _ := values["observerHours"].(float64)
				values["observerHours"] = old + jsonNum(n)
			}
		case "partial":
			partial++
		case "missing":
			missing++
		default:
			return badHour()
		}
	}
	finish()
	delete(data, "hours")
	data["days"] = days
	data["interval"] = "24h"
	env.Notes = append(env.Notes, "Daily buckets group requested UTC hours only; a complete partial calendar day may have fewer than 24 requested hours. Packet counts sum hourly distinct hashes; observerHours sums active observers per complete hour.")
	return nil
}
