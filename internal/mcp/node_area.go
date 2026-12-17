// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"sort"
	"strings"
	"time"

	"github.com/MeshCore-Beacon/beacon-server/internal/borders"
	"github.com/meshcore-go/meshcore-go"
	"github.com/paulmach/orb"
	"github.com/paulmach/orb/geojson"
)

// selectedAreaCodes expands a validated region using the same membership
// catalogue as the REST API. An empty region remains empty.
func (s *service) selectedAreaCodes(ctx context.Context, q url.Values) ([]string, error) {
	if codes := q.Get("iatas"); codes != "" {
		return strings.Split(codes, ","), nil
	}
	if region := q.Get("region"); region != "" {
		raw, err := s.areaCatalogue(ctx, "/regions")
		if err != nil {
			return nil, err
		}
		var rows []struct {
			Slug  string   `json:"slug"`
			IATAs []string `json:"iatas"`
		}
		if err := json.Unmarshal(raw, &rows); err != nil {
			return nil, err
		}
		for _, row := range rows {
			if strings.EqualFold(row.Slug, region) {
				return row.IATAs, nil
			}
		}
		return nil, &callError{Code: codeNotFound, Message: "No region matches " + quote(region) + ". Use beacon_list_areas."}
	}
	return nil, nil
}

func (s *service) loadNodeBorders(ctx context.Context, codes []string) (*borders.Local, error) {
	codes = canonicalAreaSet(codes)
	if len(codes) == 0 || len(codes) > 4 {
		return nil, errInvalid("located_in requires one to four distinct IATA borders per call. Split larger regions into smaller searches.")
	}
	var polygons []orb.Polygon
	for _, code := range codes {
		if !iataPathCode.MatchString(code) {
			return nil, &callError{Code: codeInvalidArgument, Reason: "AREA_BORDER_MISSING", Message: fmt.Sprintf("Area %q has no supported border endpoint; physical placement is unknown.", code)}
		}
		raw, err := s.get(ctx, "/iatas/"+url.PathEscape(code)+"/border", nil)
		if err != nil {
			return nil, err
		}
		if len(raw) == 0 || string(raw) == "null" {
			return nil, &callError{Code: codeInvalidArgument, Reason: "AREA_BORDER_MISSING", Message: fmt.Sprintf("Area %q has no configured border; physical placement is unknown.", code)}
		}
		feature, err := geojson.UnmarshalFeature(raw)
		if err != nil || feature == nil {
			return nil, errInvalid("Area %q has an unusable border.", code)
		}
		switch geometry := feature.Geometry.(type) {
		case orb.Polygon:
			polygons = append(polygons, geometry)
		case orb.MultiPolygon:
			polygons = append(polygons, geometry...)
		default:
			return nil, errInvalid("Area %q has an unsupported border geometry.", code)
		}
	}
	local, err := borders.New(polygons)
	if err != nil {
		return nil, errInvalid("Selected area borders cannot classify positions reliably.")
	}
	return local, nil
}

func numberPointer(v any) *float64 {
	n, ok := v.(json.Number)
	if !ok {
		return nil
	}
	f, err := n.Float64()
	if err != nil {
		return nil
	}
	return &f
}

func lastHeardInArea(row map[string]any, selected map[string]bool) int64 {
	var latest int64
	areas, _ := row["iatas"].([]any)
	for _, v := range areas {
		area, _ := v.(map[string]any)
		code, _ := area["iata"].(string)
		if !selected[code] {
			continue
		}
		n, _ := area["lastHeard"].(json.Number)
		if ms, err := n.Int64(); err == nil && ms > latest {
			latest = ms
		}
	}
	return latest
}

// Filtering uses the original REST page, not an already truncated result.
// located_in deliberately scans global candidates, including nodes never heard
// in the selected area. A sparse page is not evidence that no nodes exist.
func (s *service) searchNodesWithArea(ctx context.Context, a *searchNodesInput, q url.Values, scope map[string]any) (*envelope, error) {
	mode := orDefault(a.AreaMatch, "heard_in")
	selectedArea := q.Get("iatas") != "" || q.Get("region") != ""
	localSort := a.Sort == "lastHeardInArea"
	if !selectedArea && (mode == "located_in" || localSort || a.HeardSince != "") {
		return nil, errInvalid("areaMatch=located_in, heardSince and lastHeardInArea require iata or region.")
	}
	if mode == "located_in" && (a.HeardSince != "" || localSort) {
		return nil, errInvalid("heardSince and lastHeardInArea sorting require areaMatch=heard_in.")
	}
	if localSort && a.Cursor != "" {
		return nil, errInvalid("lastHeardInArea sorting requires a complete candidate set, without cursor.")
	}
	codes, err := s.selectedAreaCodes(ctx, q)
	if err != nil {
		return nil, err
	}
	var local *borders.Local
	if mode == "located_in" && len(codes) == 0 {
		zero := 0
		scope["areaMatch"] = mode
		scope["candidateRowsScanned"] = 0
		scope["candidatePagesScanned"] = 0
		scope["unknownPositionRows"] = 0
		scope["candidateScanHasMore"] = false
		return &envelope{Data: []any{}, Page: &pageInfo{ReturnedCount: &zero, TotalCount: &zero}, Scope: scope, Summary: "The selected region has no member areas; no physical matches."}, nil
	}
	if mode == "located_in" {
		local, err = s.loadNodeBorders(ctx, codes)
		if err != nil {
			return nil, err
		}
		q.Del("iatas")
		q.Del("region")
		scope["locationSource"] = "advert_coordinates_within_configured_geojson"
	}
	var since int64
	if a.HeardSince != "" {
		since, err = parseWhen("heardSince", a.HeardSince, time.Now())
		if err != nil {
			return nil, err
		}
		scope["heardSince"] = time.UnixMilli(since).UTC().Format(time.RFC3339Nano)
	}
	scope["areaMatch"] = mode
	if localSort {
		q.Del("sort")
		q.Del("order")
		q.Set("limit", fmt.Sprint(maxLimit))
		scope["sort"] = "lastHeardInArea"
		scope["order"] = orDefault(a.Order, "desc")
	}
	scope["effectiveQuery"] = q
	raw, err := s.get(ctx, "/nodes", q)
	if err != nil {
		return nil, err
	}
	if !selectedArea {
		return respondList(raw, listOptions{Limit: a.Limit, Detail: a.Detail, Fields: a.Fields}, scope, "node(s)")
	}
	// Keep numeric timestamps until membership and ranking are computed.
	// When local filtering creates sparse pages, spend at most three candidate
	// reads in total, never requesting more rows than there are free result slots.
	selected := map[string]bool{}
	for _, code := range codes {
		selected[code] = true
	}
	kept := make([]any, 0, valueOr(a.Limit, defaultLimit))
	unknown, scanned, pages := 0, 0, 0
	textModified := false
	var page *pageInfo
	query := cloneQuery(q)
	seenCursors := map[string]bool{}
	for {
		sh, err := shape(raw, true)
		if err != nil {
			return nil, err
		}
		rows, next, err := checkedList(sh.value, true)
		if err != nil {
			return nil, err
		}
		page = next
		pages++
		scanned += len(rows)
		textModified = textModified || sh.textModified
		if localSort && page.HasMore {
			return nil, errInvalid("lastHeardInArea requires at most 50 candidates. Narrow the name, type or area; no partial ranking is returned.")
		}
		for _, v := range rows {
			row, ok := v.(map[string]any)
			if !ok {
				return nil, &callError{Code: codeInternal, Message: "Node search returned a malformed row."}
			}
			latest := lastHeardInArea(row, selected)
			if latest > 0 {
				row["lastHeardInArea"] = time.UnixMilli(latest).UTC().Format(time.RFC3339Nano)
			} else {
				row["lastHeardInArea"] = nil
			}
			if mode == "located_in" {
				// Reuse the existing classifier as a geometry predicate, independent of node role.
				foreign := local.PossiblyForeign(int16(meshcore.AdvertTypeRepeater), numberPointer(row["lat"]), numberPointer(row["lng"]))
				if foreign == nil {
					unknown++
					continue
				}
				if *foreign {
					continue
				}
				row["locationMatch"] = "inside_configured_border"
			} else if a.HeardSince != "" && (latest == 0 || latest < since) {
				continue
			}
			kept = append(kept, row)
		}
		localFilter := mode == "located_in" || a.HeardSince != ""
		if localFilter && !localSort && len(kept) > valueOr(a.Limit, defaultLimit) {
			return nil, &callError{Code: codeInternal, Message: "Node search exceeded the requested page size; no cursor was advanced."}
		}
		if !localFilter || localSort || !page.HasMore {
			break
		}
		if page.NextCursor == "" || seenCursors[page.NextCursor] || page.NextCursor == a.Cursor {
			return nil, &callError{Code: codeInternal, Message: "Node search did not return a progressing continuation."}
		}
		seenCursors[page.NextCursor] = true
		if len(kept) >= valueOr(a.Limit, defaultLimit) || pages >= 3 || budgetFrom(ctx).remainingReads() == 0 || ctx.Err() != nil {
			break
		}
		query.Del("cursor")
		query.Del("pageCursor")
		if err := applyCursor(page.NextCursor, query); err != nil {
			return nil, err
		}
		query.Set("limit", fmt.Sprint(valueOr(a.Limit, defaultLimit)-len(kept)))
		raw, err = s.get(ctx, "/nodes", query)
		if err != nil {
			return nil, err
		}
	}
	if localSort {
		asc := a.Order == "asc"
		sort.SliceStable(kept, func(i, j int) bool {
			x, y := kept[i].(map[string]any), kept[j].(map[string]any)
			l, r := lastHeardInArea(x, selected), lastHeardInArea(y, selected)
			if l == r {
				return fmt.Sprint(x["id"]) < fmt.Sprint(y["id"])
			}
			if l == 0 {
				return false
			}
			if r == 0 {
				return true
			}
			if asc {
				return l < r
			}
			return l > r
		})
		total := len(kept)
		page.TotalCount = &total
		if total > valueOr(a.Limit, defaultLimit) {
			kept = kept[:valueOr(a.Limit, defaultLimit)]
			page.Truncated = true
		}
	}
	n := len(kept)
	page.ReturnedCount = &n
	scope["candidateRowsScanned"] = scanned
	scope["candidatePagesScanned"] = pages
	if pages > 1 {
		scope["lastCandidateQuery"] = query
	}
	scope["unknownPositionRows"] = unknown
	scope["candidateScanHasMore"] = page.HasMore
	if localSort {
		scope["rankingScope"] = "complete_bounded_candidate_set"
	}
	final := shaped{userText: true, textModified: textModified}
	data := final.walk("", kept, detailed(a.Detail, a.Fields))
	env := &envelope{Data: data, Page: page, Scope: scope,
		Summary: fmt.Sprintf("%d matching node(s) from %d candidate rows. Area match: %s.", n, scanned, mode),
		Notes:   final.appendNotes([]string{"Advertised positions are self-reported, not independently verified. Historical hearing is not physical placement."})}
	if page.HasMore {
		env.Summary += " Candidate scan incomplete; continue with page.nextCursor even if no matches were returned."
		env.Notes = append(env.Notes, "More candidate pages exist; this is not a complete area result. Reuse all filters with page.nextCursor.")
	}
	if unknown > 0 {
		env.Notes = append(env.Notes, "Nodes with missing or invalid coordinates were excluded from physical matches, not classified as outside.")
	}
	return env, nil
}
