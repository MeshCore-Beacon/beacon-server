// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/url"
	"slices"
	"strconv"
	"strings"
)

// areaQuery works out whether a value is an IATA code or a region slug, using the server's own list.
func areaQuery(ctx context.Context, s *service, value string) (url.Values, string, error) {
	raw, err := s.areaCatalogue(ctx, "/iatas")
	if err != nil {
		return nil, "", err
	}
	var rows []struct {
		IATA string `json:"iata"`
	}
	if err := json.Unmarshal(raw, &rows); err != nil {
		return nil, "", err
	}
	code := strings.ToUpper(value)
	for _, r := range rows {
		if r.IATA == code {
			return url.Values{"iatas": {code}}, code, nil
		}
	}
	if len(value) > 64 || strings.ContainsAny(value, "/?#&= ") {
		return nil, "", errInvalid("%q is not an IATA code or a region slug. Use beacon_list_areas.", value)
	}
	raw, err = s.areaCatalogue(ctx, "/regions")
	if err != nil {
		return nil, "", err
	}
	var regions []struct {
		Slug string `json:"slug"`
	}
	if err := json.Unmarshal(raw, &regions); err != nil {
		return nil, "", err
	}
	for _, r := range regions {
		if strings.EqualFold(r.Slug, value) {
			return url.Values{"region": {r.Slug}}, r.Slug, nil
		}
	}
	return nil, "", &callError{Code: codeNotFound, Reason: "UNKNOWN_AREA", Message: "No area matches " + quote(value) + ". Use beacon_list_areas to see the codes and regions."}
}

func moreTools() []*tool {
	return []*tool{
		newTool("beacon_compare_areas", "Compare two areas", "Compare area rollups and historical node types; windows are independent and areas may overlap.",
			func(ctx context.Context, s *service, a *compareAreasInput) (*envelope, error) {
				out := map[string]any{}
				scope := map[string]any{}
				var firstSet []string
				queries := map[string]url.Values{}
				labels := map[string]string{}
				overlap := []string{}
				for _, side := range []string{"areaA", "areaB"} {
					q, label, err := areaQuery(ctx, s, map[string]string{"areaA": a.AreaA, "areaB": a.AreaB}[side])
					if err != nil {
						return nil, err
					}
					codes, err := s.selectedAreaCodes(ctx, q)
					if err != nil {
						return nil, err
					}
					codes = canonicalAreaSet(codes)
					if side == "areaB" && strings.Join(firstSet, ",") == strings.Join(codes, ",") {
						return nil, errInvalid("areaA and areaB must select distinct IATA sets.")
					}
					if side == "areaA" {
						firstSet = codes
					} else {
						for _, code := range codes {
							if contains(firstSet, code) {
								overlap = append(overlap, code)
							}
						}
					}
					scope[side+"IATAs"] = codes
					queries[side], labels[side] = q, label
				}
				scope["overlappingIATAs"] = overlap
				for _, side := range []string{"areaA", "areaB"} {
					q, label := queries[side], labels[side]
					part := map[string]any{"area": label}
					for _, read := range [][2]string{{"overview", "/stats/overview"}, {"nodeTypes", "/stats/node-types"}} {
						raw, err := s.get(ctx, read[1], q)
						if err != nil {
							return nil, err
						}
						sh, err := shapeFor(ctx, raw, detailed(a.Detail, ""))
						if err != nil {
							return nil, err
						}
						part[read[0]] = sh.value
					}
					out[side], scope[side] = part, label
				}
				env := &envelope{Data: out, Scope: scope,
					Summary: "Two separate snapshots of up to 24 rolled hours; see each windowHours. Packet counts sum hourly distinct hashes. Node counts reflect historical area association, not physical placement."}
				if len(overlap) > 0 {
					env.Notes = append(env.Notes, "These areas overlap. Their observations and node counts are not independent; do not sum them.")
				}
				return env, nil
			},
			enumConstraint("detail", []string{"concise", "detailed"})),
		newTool("beacon_compare_nodes", "Compare two nodes", "Compare two nodes: type, last seen, clock, neighbor count and originated activity over 24h/7d.",
			func(ctx context.Context, s *service, a *compareNodesInput) (*envelope, error) {
				rng := a.Range
				if rng == "" {
					rng = "24h"
				}
				out, scope := map[string]any{}, map[string]any{"range": rng}
				resolved := map[string]*entity{}
				for _, side := range []string{"nodeA", "nodeB"} {
					e, env, err := s.resolveNode(ctx, map[string]string{"nodeA": a.NodeA, "nodeB": a.NodeB}[side], nil)
					if e == nil {
						return choiceWithResolved(env, side, scope), err
					}
					if side == "nodeB" && scope["nodeAId"] == e.ID {
						return nil, errInvalid("nodeA and nodeB must be distinct.")
					}
					resolved[side], scope[side+"Id"] = e, e.ID
				}
				for _, side := range []string{"nodeA", "nodeB"} {
					e := resolved[side]
					part := map[string]any{}
					for _, read := range []struct {
						key, path string
						q         url.Values
					}{{"node", "", nil}, {"activity", "/activity", url.Values{"range": {rng}}}} {
						raw, err := s.get(ctx, "/nodes/"+e.ID+read.path, read.q)
						if err != nil {
							return nil, err
						}
						sh, err := shapeFor(ctx, raw, false)
						if err != nil {
							return nil, err
						}
						if read.key == "node" {
							if _, err := entityDetail(sh.value, e.ID); err != nil {
								return nil, err
							}
						}
						part[read.key] = trimDiagnosis(read.key, sh.value)
					}
					if node, ok := part["node"].(map[string]any); ok {
						delete(node, "neighbors")
						delete(node, "neighborsShown")
					}
					out[side], scope[side+"Id"] = part, e.ID
				}
				return &envelope{Data: out, Scope: scope, Notes: []string{untrustedNote},
					Summary: "Two nodes over the same window. Heard counts depend on which observers are near each node."}, nil
			},
			enumConstraint("range", []string{"24h", "168h"}),
			enumConstraint("onAmbiguous", []string{"return_candidates", "ask_user"})),
		newTool("beacon_list_observer_directory", "Observer directory with traffic", "Rank observers by traffic over 7 days by default, up to 31 days.",
			func(ctx context.Context, s *service, a *listObserverDirectoryInput) (*envelope, error) {
				q, scope := url.Values{"limit": {strconv.Itoa(valueOr(a.Limit, defaultLimit))}}, map[string]any{}
				if err := area(a.IATA, a.Region, q, scope); err != nil {
					return nil, err
				}
				// The REST cursor is only valid with the window of the page it came from, so this
				// tool's cursor carries the window with it.
				if a.Cursor != "" {
					if err := applyDirectoryCursor(a.Cursor, q); err != nil {
						return nil, err
					}
				} else if err := window(a.Since, a.Until, q, scope, 0, false); err != nil {
					return nil, err
				}
				setStr(q, "name", a.Name)
				setStr(q, "status", a.Status)
				setStr(q, "type", a.Type)
				setStr(q, "broker", a.Broker)
				setStr(q, "scope", a.Scope)
				setStr(q, "sort", a.Sort)
				if err := s.validateAreaQuery(ctx, q); err != nil {
					return nil, err
				}
				scope["effectiveQuery"] = q
				raw, err := s.get(ctx, "/observers/directory", q)
				if err != nil {
					return nil, err
				}
				sh, err := shapeFor(ctx, raw, detailed(a.Detail, ""))
				if err != nil {
					return nil, err
				}
				items, page, err := checkedList(sh.value, true)
				if err != nil {
					return nil, err
				}
				if page.HasMore {
					page.NextCursor = directoryCursor(raw)
					// Keep the upstream claim; the shared continuation guard will fail
					// explicitly if an advertised page has no usable cursor.
				}
				if m, ok := sh.value.(map[string]any); ok {
					for _, k := range []string{"windowStart", "windowEnd", "coverage"} {
						if v, ok := m[k]; ok {
							scope[k] = v
						}
					}
				}
				return &envelope{Data: items, Page: page, Scope: scope, Notes: []string{untrustedNote},
					Summary: strconv.Itoa(count(items)) + " observer(s) with their traffic in the window."}, nil
			},
			enumConstraint("status", []string{"online", "offline"}),
			enumConstraint("sort", []string{"traffic", "name"}),
			intConstraint("limit", 1, maxLimit),
			enumConstraint("detail", []string{"concise", "detailed"})),
		newTool("beacon_list_observer_adverts", "Adverts heard by an observer", "Recent adverts heard by an observer, with originating node, path and signal.",
			func(ctx context.Context, s *service, a *listObserverAdvertsInput) (*envelope, error) {
				e, env, err := observerFor(ctx, s, a.Observer, a.IATA, a.Region)
				if e == nil {
					return env, err
				}
				q := url.Values{"limit": {strconv.Itoa(valueOr(a.Limit, defaultLimit))}}
				if err := applyCursor(a.Cursor, q); err != nil {
					return nil, err
				}
				raw, err := s.get(ctx, "/observers/"+e.ID+"/adverts", q)
				if err != nil {
					return nil, err
				}
				return respondList(raw, listOptions{Limit: a.Limit, Detail: a.Detail}, entityScope("observer", e), "advert(s)")
			},
			enumConstraint("detail", []string{"concise", "detailed"}),
			intConstraint("limit", 1, maxLimit),
			enumConstraint("onAmbiguous", []string{"return_candidates", "ask_user"})),
		newTool("beacon_list_brokers", "List MQTT brokers", "MQTT connections/status or original sources over 30 days; not radio hops.",
			func(ctx context.Context, s *service, a *listBrokersInput) (*envelope, error) {
				path := "/brokers"
				if a.Kind == "sources" {
					path = "/brokers/sources"
				}
				raw, err := s.get(ctx, path, nil)
				if err != nil {
					return nil, err
				}
				if a.Limit == nil {
					a.Limit = ptr(maxLimit)
				}
				return respondList(raw, listOptions{Limit: a.Limit}, map[string]any{"kind": orDefault(a.Kind, "connections")}, "broker(s)")
			},
			enumConstraint("kind", []string{"connections", "sources"}),
			intConstraint("limit", 1, maxLimit)),
		newTool("beacon_list_scopes", "Transport scopes", "Transport scopes in an area, or global details by exact case-sensitive name.",
			func(ctx context.Context, s *service, a *listScopesInput) (*envelope, error) {
				if name := a.Name; name != "" {
					if a.IATA != "" || a.Region != "" {
						return nil, errInvalid("Named scope detail is global; omit iata and region, or list scopes by area without name.")
					}
					if name == "." || name == ".." || strings.ContainsAny(name, "/?") || len(name) > 64 {
						return nil, errInvalid("%q is not a scope name.", name)
					}
					raw, err := s.get(ctx, "/scopes/"+url.PathEscape(name), nil)
					if err != nil {
						return nil, err
					}
					return respondOne(raw, detailed(a.Detail, ""), map[string]any{"scope": name}, "Scope detail.")
				}
				q, scope := url.Values{}, map[string]any{}
				if err := area(a.IATA, a.Region, q, scope); err != nil {
					return nil, err
				}
				if err := s.validateAreaQuery(ctx, q); err != nil {
					return nil, err
				}
				scope["effectiveQuery"] = q
				raw, err := s.get(ctx, "/scopes", q)
				if err != nil {
					return nil, err
				}
				if a.Limit == nil {
					a.Limit = ptr(maxLimit)
				}
				return respondList(raw, listOptions{Limit: a.Limit, Detail: a.Detail}, scope, "scope(s)")
			},
			intConstraint("limit", 1, maxLimit),
			enumConstraint("detail", []string{"concise", "detailed"})),
	}
}

// pickTelemetry narrows telemetry points to one field and/or one sensor channel, so a question
// about humidity on channel 2 does not pull every reading into the conversation.
func pickTelemetry(v any, metric string, channel int) (any, bool) {
	m, ok := v.(map[string]any)
	if !ok {
		return v, false
	}
	points, ok := m["points"].([]any)
	if !ok {
		return v, false
	}
	found := false
	kept := make([]any, 0, len(points))
	for _, p := range points {
		point, ok := p.(map[string]any)
		if !ok {
			continue
		}
		out := map[string]any{}
		for _, k := range []string{"t", "readings"} {
			if val, ok := point[k]; ok {
				out[k] = val
			}
		}
		if metric == "" {
			for k, val := range point {
				if k != "sensors" {
					out[k] = val
				}
			}
		} else if val, ok := point[metric]; ok && metric != "sensors" {
			out[metric], found = val, true
		}
		var sensors []any
		list, _ := point["sensors"].([]any)
		for _, sv := range list {
			sensor, ok := sv.(map[string]any)
			if !ok {
				continue
			}
			if channel > 0 {
				if n, _ := sensor["channel"].(json.Number); n.String() != strconv.Itoa(channel) {
					continue
				}
			}
			if metric == "" {
				sensors, found = append(sensors, sensor), true
				continue
			}
			if val, ok := sensor[metric]; ok {
				sensors, found = append(sensors, map[string]any{"channel": sensor["channel"], metric: val}), true
			}
		}
		if len(sensors) > 0 {
			out["sensors"] = sensors
		}
		if len(out) > 2 {
			kept = append(kept, out)
		}
	}
	m["points"] = kept
	return m, found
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

func applyDirectoryCursor(token string, q url.Values) error {
	bad := errInvalid("cursor is not valid. Pass page.nextCursor from the previous call unchanged.")
	raw, err := base64.RawURLEncoding.DecodeString(token)
	key, value, ok := strings.Cut(string(raw), "=")
	parts := strings.Split(value, ",")
	if err != nil || !ok || key != "dir" || len(parts) != 3 {
		return bad
	}
	for _, p := range parts {
		if n, err := strconv.ParseInt(p, 10, 64); err != nil || n <= 0 {
			return bad
		}
	}
	q.Set("cursor", parts[0])
	q.Set("since", parts[1])
	q.Set("until", parts[2])
	return nil
}

func canonicalAreaSet(codes []string) []string {
	out := append([]string(nil), codes...)
	for i := range out {
		out[i] = strings.ToUpper(strings.TrimSpace(out[i]))
	}
	slices.Sort(out)
	return slices.Compact(out)
}
