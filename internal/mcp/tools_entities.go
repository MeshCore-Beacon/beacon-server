// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"context"
	"errors"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// nodeFor resolves the node argument, optionally narrowed by the area arguments.
func nodeFor(ctx context.Context, s *service, node, iata, region string) (*entity, *envelope, error) {
	q := url.Values{}
	if err := area(iata, region, q, map[string]any{}); err != nil {
		return nil, nil, err
	}
	if err := s.validateAreaQuery(ctx, q); err != nil {
		return nil, nil, err
	}
	e, env, err := s.resolveNode(ctx, node, q)
	return e, choice(env, "node"), err
}

func observerFor(ctx context.Context, s *service, observer, iata, region string) (*entity, *envelope, error) {
	q := url.Values{}
	if err := area(iata, region, q, map[string]any{}); err != nil {
		return nil, nil, err
	}
	if err := s.validateAreaQuery(ctx, q); err != nil {
		return nil, nil, err
	}
	e, env, err := s.resolveObserver(ctx, observer, q)
	return e, choice(env, "observer"), err
}

// choice records which argument an ambiguous answer belongs to.
func choice(env *envelope, argName string) *envelope {
	if env != nil && env.Status == "ambiguous" {
		env.choiceArg = argName
		if env.Scope == nil {
			env.Scope = map[string]any{}
		}
		env.Scope["choiceArgument"] = argName
	}
	return env
}

// A caller without interactive elicitation can retain the resolved side.
func choiceWithResolved(env *envelope, argName string, scope map[string]any) *envelope {
	env = choice(env, argName)
	if env == nil || env.Status != "ambiguous" {
		return env
	}
	resolved := map[string]string{}
	for _, key := range []string{"nodeA", "nodeB", "observerA", "observerB"} {
		value, _ := scope[key].(string)
		if value == "" {
			value, _ = scope[key+"Id"].(string)
		}
		if uuidSpec.MatchString(value) {
			resolved[key] = value
		}
	}
	if len(resolved) > 0 {
		env.Scope["resolvedChoices"] = resolved
	}
	return env
}

// Entity detail must describe the requested identity, not merely decode as JSON.
func entityDetail(v any, id string) (map[string]any, error) {
	row, ok := v.(map[string]any)
	returned, _ := row["id"].(string)
	if !ok || !uuidSpec.MatchString(returned) || !strings.EqualFold(returned, id) {
		return nil, &callError{Code: codeInternal, Message: "Entity detail returned an invalid or mismatched identity."}
	}
	return row, nil
}

func entityScope(kind string, e *entity) map[string]any {
	scope := map[string]any{kind + "Id": e.ID}
	if e.Name != "" {
		scope[kind+"Name"] = e.Name
	}
	return scope
}

func (s *service) nodeLinks(id string) map[string]any {
	links := map[string]any{"resource": "beacon://nodes/" + id}
	if s.webURL != "" {
		links["web"] = s.webURL + "/?node=" + url.QueryEscape(id)
	}
	return links
}

func (s *service) packetLinks(hash string) map[string]any {
	links := map[string]any{"resource": "beacon://packets/" + hash}
	if s.webURL != "" {
		links["web"] = s.webURL + "/?hash=" + url.QueryEscape(hash) + "&analyze=1"
	}
	return links
}

func entityTools() []*tool {
	return []*tool{
		newTool("beacon_find_entity", "Find a node or observer", "Find nodes/observers by name, UUID or key; return up to five candidates per kind.",
			func(ctx context.Context, s *service, a *findEntityInput) (*envelope, error) {
				q, scope := url.Values{}, map[string]any{"query": a.Query}
				if err := area(a.IATA, a.Region, q, scope); err != nil {
					return nil, err
				}
				if err := s.validateAreaQuery(ctx, q); err != nil {
					return nil, err
				}
				scope["effectiveQuery"] = q
				kind := a.Kind
				out := map[string]any{}
				total := 0
				if id := a.Query; uuidSpec.MatchString(id) {
					// The other tools fetch a UUID and find out; this one has to check for itself.
					for label, path := range map[string]string{"nodes": "/nodes/", "observers": "/observers/"} {
						if kind != "any" && kind != "" && kind+"s" != label {
							continue
						}
						raw, err := s.get(ctx, path+strings.ToLower(id), nil)
						var ce *callError
						if errors.As(err, &ce) && ce.Code == codeNotFound {
							continue
						}
						if err != nil {
							return nil, err
						}
						sh, err := shapeFor(ctx, raw, false)
						if err != nil {
							return nil, err
						}
						m, err := entityDetail(sh.value, strings.ToLower(id))
						if err != nil {
							return nil, err
						}
						out[label] = []map[string]any{keep(m, "id", "name", "displayName", "nodeTypeName", "iata", "status", "lastSeen")}
						total++
					}
					if total == 0 {
						return &envelope{Status: "not_found", Scope: scope, Summary: "Nothing has the ID " + quote(id) + "."}, nil
					}
					return &envelope{Data: out, Scope: scope, Notes: []string{untrustedNote}, Summary: strconv.Itoa(total) + " match(es)."}, nil
				}
				collect := func(label string, e *entity, env *envelope) {
					list := []map[string]any{}
					if e != nil {
						m := map[string]any{"id": e.ID}
						if e.Name != "" {
							m["name"] = e.Name
						}
						list = append(list, m)
					} else if env != nil {
						list = append(list, env.Candidates...)
						if env.Page != nil && env.Page.Truncated {
							scope[label+"CandidatesTruncated"] = true
						}
					}
					out[label] = list
					total += len(list)
				}
				if kind != "observer" {
					e, env, err := s.resolveNode(ctx, a.Query, q)
					if err != nil {
						return nil, err
					}
					collect("nodes", e, env)
				}
				if kind != "node" {
					e, env, err := s.resolveObserver(ctx, a.Query, q)
					if err != nil {
						return nil, err
					}
					collect("observers", e, env)
				}
				if total == 0 {
					return &envelope{Status: "not_found", Scope: scope, Summary: "Nothing matches " + quote(a.Query) + "."}, nil
				}
				return &envelope{Data: out, Scope: scope, Notes: []string{untrustedNote},
					Summary: strconv.Itoa(total) + " match(es). Pass an id to the other tools."}, nil
			},
			enumConstraint("kind", []string{"any", "node", "observer"})),
		newTool("beacon_search_nodes", "Search nodes", "Browse nodes by area, type, name, scope or poller role; page counts are not totals.",
			func(ctx context.Context, s *service, a *searchNodesInput) (*envelope, error) {
				q, scope := url.Values{"limit": {strconv.Itoa(valueOr(a.Limit, defaultLimit))}}, map[string]any{}
				if err := area(a.IATA, a.Region, q, scope); err != nil {
					return nil, err
				}
				if err := applyCursor(a.Cursor, q); err != nil {
					return nil, err
				}
				setStr(q, "name", a.Name)
				setStr(q, "typeName", a.Type)
				setStr(q, "scope", a.Scope)
				setStr(q, "sort", a.Sort)
				setStr(q, "order", a.Order)
				if v, ok := optionalBool(a.Poller); ok {
					q.Set("poller", strconv.FormatBool(v))
				}
				if err := s.validateAreaQuery(ctx, q); err != nil {
					return nil, err
				}
				return s.searchNodesWithArea(ctx, a, q, scope)
			},
			enumConstraint("areaMatch", []string{"heard_in", "located_in"}),
			enumConstraint("type", []string{"companion", "repeater", "room_server", "sensor"}),
			enumConstraint("sort", []string{"lastSeen", "name", "type", "neighbors", "lastHeardInArea"}),
			enumConstraint("order", []string{"asc", "desc"}),
			intConstraint("limit", 1, maxLimit),
			enumConstraint("detail", []string{"concise", "detailed"})),
		newTool("beacon_get_node", "Get a node", "Node identity, type, advertised location, last seen, clock, neighbors and polling.",
			func(ctx context.Context, s *service, a *getNodeInput) (*envelope, error) {
				e, env, err := nodeFor(ctx, s, a.Node, a.IATA, a.Region)
				if e == nil {
					return env, err
				}
				raw, err := s.get(ctx, "/nodes/"+e.ID, nil)
				if err != nil {
					return nil, err
				}
				sh, err := shapeFor(ctx, raw, detailed(a.Detail, ""))
				if err != nil {
					return nil, err
				}
				node, err := entityDetail(sh.value, e.ID)
				if err != nil {
					return nil, err
				}
				notes := []string{untrustedNote}
				if list, ok := node["neighbors"].([]any); ok {
					if max := valueOr(a.NeighborLimit, 10); len(list) > max {
						node["neighbors"] = list[:max]
						notes = append(notes, strconv.Itoa(len(list))+" neighbors are known; only the first "+strconv.Itoa(max)+" are shown.")
					}
				}
				if polling, err := s.get(ctx, "/nodes/"+e.ID+"/polling", nil); err == nil {
					if p, err := shapeFor(ctx, polling, detailed(a.Detail, "")); err == nil && p.value != nil {
						node["polling"] = p.value
					} else {
						notes = append(notes, "Polling detail is unavailable; absence does not mean this node is not polled.")
					}
				} else {
					notes = append(notes, "Polling detail is unavailable; absence does not mean this node is not polled.")
				}
				name, _ := node["name"].(string)
				return &envelope{Data: node, Scope: entityScope("node", &entity{ID: e.ID, Name: name}),
					Links: s.nodeLinks(e.ID), Notes: notes, Summary: "Node " + quote(name) + "."}, nil
			},
			enumConstraint("detail", []string{"concise", "detailed"}),
			intConstraint("neighborLimit", 0, 50),
			enumConstraint("onAmbiguous", []string{"return_candidates", "ask_user"})),
		newTool("beacon_get_node_activity", "Node activity history", "Hourly hearings of packets originated by a node, over a trailing window.",
			func(ctx context.Context, s *service, a *getNodeActivityInput) (*envelope, error) {
				e, env, err := nodeFor(ctx, s, a.Node, a.IATA, a.Region)
				if e == nil {
					return env, err
				}
				q := url.Values{}
				setStr(q, "range", a.Range)
				raw, err := s.get(ctx, "/nodes/"+e.ID+"/activity", q)
				if err != nil {
					return nil, err
				}
				return respondOne(raw, detailed(a.Detail, ""), entityScope("node", e), "Hourly originated activity.")
			},
			enumConstraint("detail", []string{"concise", "detailed"}),
			enumConstraint("onAmbiguous", []string{"return_candidates", "ask_user"})),
		newTool("beacon_get_node_telemetry", "Node telemetry history", "Battery, temperature, uptime and sensors for a polled node; missing is not zero.",
			func(ctx context.Context, s *service, a *getNodeTelemetryInput) (*envelope, error) {
				e, env, err := nodeFor(ctx, s, a.Node, a.IATA, a.Region)
				if e == nil {
					return env, err
				}
				q := url.Values{}
				setStr(q, "range", a.Range)
				setStr(q, "interval", a.Interval)
				if v, _ := optionalBool(a.IncludeUntrusted); v {
					q.Set("include", "untrusted")
				}
				metric := a.Metric
				if metric != "" && !fieldName.MatchString(metric) {
					return nil, errInvalid("metric must be a field name such as batteryMv or humidityPct.")
				}
				raw, err := s.get(ctx, "/nodes/"+e.ID+"/telemetry", q)
				if err != nil {
					return nil, err
				}
				env, err = respondOne(raw, detailed(a.Detail, ""), entityScope("node", e), "Telemetry history.")
				if err != nil || (metric == "" && a.SensorChannel == nil) {
					return env, err
				}
				data, found := pickTelemetry(env.Data, metric, valueOr(a.SensorChannel, 0))
				env.Data = data
				if metric != "" {
					env.Scope["metric"] = metric
				}
				if a.SensorChannel != nil {
					env.Scope["sensorChannel"] = valueOr(a.SensorChannel, 0)
				}
				if !found {
					env.Notes = append(env.Notes, "No reading in this window carried that field or channel. That means not reported, not zero.")
				}
				return env, nil
			},
			enumConstraint("detail", []string{"concise", "detailed"}),
			enumConstraint("range", []string{"24h", "72h", "168h", "720h"}),
			enumConstraint("interval", []string{"1h", "6h", "24h"}),
			intConstraint("sensorChannel", 1, 255),
			enumConstraint("onAmbiguous", []string{"return_candidates", "ask_user"})),
		newTool("beacon_list_node_packets", "Packets from a node", "Recent observations of packets originated by a node, newest first.",
			func(ctx context.Context, s *service, a *listNodePacketsInput) (*envelope, error) {
				e, env, err := nodeFor(ctx, s, a.Node, a.IATA, a.Region)
				if e == nil {
					return env, err
				}
				q := url.Values{"limit": {strconv.Itoa(valueOr(a.Limit, defaultLimit))}}
				if err := applyCursor(a.Cursor, q); err != nil {
					return nil, err
				}
				raw, err := s.get(ctx, "/nodes/"+e.ID+"/observations", q)
				if err != nil {
					return nil, err
				}
				return respondList(raw, listOptions{Limit: a.Limit, Detail: a.Detail}, entityScope("node", e), "observation(s)")
			},
			enumConstraint("detail", []string{"concise", "detailed"}),
			intConstraint("limit", 1, maxLimit),
			enumConstraint("onAmbiguous", []string{"return_candidates", "ask_user"})),
		newTool("beacon_get_polling_status", "Polling status of a node", "Assigned poller, standbys, foreign pollers and targets; read-only status.",
			func(ctx context.Context, s *service, a *getPollingStatusInput) (*envelope, error) {
				e, env, err := nodeFor(ctx, s, a.Node, a.IATA, a.Region)
				if e == nil {
					return env, err
				}
				out := map[string]any{}
				for key, path := range map[string]string{"polledBy": "/polling", "polls": "/poller"} {
					raw, err := s.get(ctx, "/nodes/"+e.ID+path, nil)
					if err != nil {
						return nil, err
					}
					sh, err := shapeFor(ctx, raw, detailed(a.Detail, ""))
					if err != nil {
						return nil, err
					}
					out[key] = sh.value
				}
				return &envelope{Data: out, Scope: entityScope("node", e), Notes: []string{untrustedNote},
					Summary: "Polling status. polled=true means a reading was stored at some point, not that polling works now."}, nil
			},
			enumConstraint("detail", []string{"concise", "detailed"}),
			enumConstraint("onAmbiguous", []string{"return_candidates", "ask_user"})),
		newTool("beacon_list_latest_telemetry", "Latest telemetry of polled nodes", "Latest battery and temperature readings of polled nodes in an area.",
			func(ctx context.Context, s *service, a *listLatestTelemetryInput) (*envelope, error) {
				q, scope := url.Values{}, map[string]any{}
				if err := area(a.IATA, a.Region, q, scope); err != nil {
					return nil, err
				}
				if err := s.validateAreaQuery(ctx, q); err != nil {
					return nil, err
				}
				scope["effectiveQuery"] = q
				raw, err := s.get(ctx, "/nodes/telemetry/latest", q)
				if err != nil {
					return nil, err
				}
				sh, err := shapeFor(ctx, raw, detailed(a.Detail, ""))
				if err != nil {
					return nil, err
				}
				m, ok := sh.value.(map[string]any)
				if !ok {
					return nil, &callError{Code: codeInternal, Message: "Latest telemetry returned a malformed object."}
				}
				rows, _, err := checkedList(m["items"], false)
				if err != nil {
					return nil, err
				}
				items, page := truncateList(rows, valueOr(a.Limit, defaultLimit))
				env := &envelope{Data: items, Page: page, Scope: scope, Notes: []string{untrustedNote},
					Summary: strconv.Itoa(count(items)) + " polled node(s)."}
				if page != nil {
					env.Summary = strconv.Itoa(count(m["items"])) + " polled node(s); showing the first " + strconv.Itoa(valueOr(a.Limit, defaultLimit)) + ". Narrow the area to see the rest."
				}
				return env, nil
			},
			intConstraint("limit", 1, maxLimit),
			enumConstraint("detail", []string{"concise", "detailed"})),
		newTool("beacon_search_observers", "Search observers", "Browse observers by area, status, type, broker, name or scope; status is last reported.",
			func(ctx context.Context, s *service, a *searchObserversInput) (*envelope, error) {
				q, scope := url.Values{"limit": {strconv.Itoa(valueOr(a.Limit, defaultLimit))}}, map[string]any{}
				if err := area(a.IATA, a.Region, q, scope); err != nil {
					return nil, err
				}
				if err := applyCursor(a.Cursor, q); err != nil {
					return nil, err
				}
				setStr(q, "name", a.Name)
				setStr(q, "status", a.Status)
				setStr(q, "type", a.Type)
				setStr(q, "broker", a.Broker)
				setStr(q, "scope", a.Scope)
				if err := s.validateAreaQuery(ctx, q); err != nil {
					return nil, err
				}
				scope["effectiveQuery"] = q
				raw, err := s.get(ctx, "/observers", q)
				if err != nil {
					return nil, err
				}
				env, err := respondList(raw, listOptions{Limit: a.Limit, Detail: a.Detail, Fields: a.Fields}, scope, "observer(s)")
				if err != nil {
					return nil, err
				}
				if want, _ := optionalBool(a.IncludeTypeFacets); want {
					s.addObserverTypeFacets(ctx, env, q)
				}
				return env, nil
			},
			enumConstraint("status", []string{"online", "offline"}),
			intConstraint("limit", 1, maxLimit),
			enumConstraint("detail", []string{"concise", "detailed"})),
		newTool("beacon_get_observer", "Get an observer", "Observer identity, area, status, radio settings, firmware, brokers, battery and uptime.",
			func(ctx context.Context, s *service, a *getObserverInput) (*envelope, error) {
				e, env, err := observerFor(ctx, s, a.Observer, a.IATA, a.Region)
				if e == nil {
					return env, err
				}
				raw, err := s.get(ctx, "/observers/"+e.ID, nil)
				if err != nil {
					return nil, err
				}
				env, err = respondOne(raw, detailed(a.Detail, ""), entityScope("observer", e), "Observer details. status is as last reported.")
				if err != nil {
					return nil, err
				}
				if _, err := entityDetail(env.Data, e.ID); err != nil {
					return nil, err
				}
				return env, nil
			},
			enumConstraint("detail", []string{"concise", "detailed"}),
			enumConstraint("onAmbiguous", []string{"return_candidates", "ask_user"})),
		newTool("beacon_get_observer_activity", "Observer activity history", "Observer heard-activity history for a trailing window.",
			func(ctx context.Context, s *service, a *getObserverActivityInput) (*envelope, error) {
				e, env, err := observerFor(ctx, s, a.Observer, a.IATA, a.Region)
				if e == nil {
					return env, err
				}
				q := url.Values{}
				setStr(q, "range", a.Range)
				setStr(q, "interval", a.Interval)
				if v := a.Until; v != "" {
					ms, err := parseWhen("until", v, time.Now())
					if err != nil {
						return nil, err
					}
					q.Set("until", strconv.FormatInt(ms, 10))
				}
				raw, err := s.get(ctx, "/observers/"+e.ID+"/activity", q)
				if err != nil {
					return nil, err
				}
				return respondOne(raw, detailed(a.Detail, ""), entityScope("observer", e), "Heard-activity history.")
			},
			enumConstraint("detail", []string{"concise", "detailed"}),
			enumConstraint("interval", []string{"5m", "15m", "1h", "6h", "24h"}),
			enumConstraint("onAmbiguous", []string{"return_candidates", "ask_user"})),
		newTool("beacon_get_observer_telemetry", "Observer telemetry history", "Observer battery, uptime, airtime and noise floor; readings can be stale or partial.",
			func(ctx context.Context, s *service, a *getObserverTelemetryInput) (*envelope, error) {
				e, env, err := observerFor(ctx, s, a.Observer, a.IATA, a.Region)
				if e == nil {
					return env, err
				}
				q := url.Values{}
				setStr(q, "range", a.Range)
				setStr(q, "interval", a.Interval)
				raw, err := s.get(ctx, "/observers/"+e.ID+"/telemetry", q)
				if err != nil {
					return nil, err
				}
				sh, err := shapeFor(ctx, raw, detailed(a.Detail, ""))
				if err != nil {
					return nil, err
				}
				// Snapshots can run to thousands of rows; keep the newest.
				data := sh.value
				notes := []string{}
				if m, ok := data.(map[string]any); ok {
					for _, key := range []string{"points", "items"} {
						if list, ok := m[key].([]any); ok && len(list) > 200 {
							m[key] = list[len(list)-200:]
							notes = append(notes, "Only the newest 200 of "+strconv.Itoa(len(list))+" points are shown. Use a shorter range or a larger interval for the rest.")
						}
					}
				}
				return &envelope{Data: data, Scope: entityScope("observer", e), Notes: notes, Summary: "Telemetry history."}, nil
			},
			enumConstraint("detail", []string{"concise", "detailed"}),
			enumConstraint("interval", []string{"1h", "6h", "24h"}),
			enumConstraint("onAmbiguous", []string{"return_candidates", "ask_user"})),
		newTool("beacon_diagnose_node", "Diagnose a node", "Node details, activity (24h/7d), polling and latest hourly telemetry for diagnosis.",
			func(ctx context.Context, s *service, a *diagnoseNodeInput) (*envelope, error) {
				e, env, err := nodeFor(ctx, s, a.Node, a.IATA, a.Region)
				if e == nil {
					return env, err
				}
				out := map[string]any{}
				notes := []string{untrustedNote}
				rng := a.Range
				if rng == "" {
					rng = "24h"
				}
				parts := []struct {
					key, path string
					q         url.Values
					must      bool
				}{
					{"node", "", nil, true},
					{"activity", "/activity", url.Values{"range": {rng}}, false},
					{"polling", "/polling", nil, false},
					{"telemetry", "/telemetry", url.Values{"range": {"24h"}}, false},
				}
				for _, p := range parts {
					raw, err := s.get(ctx, "/nodes/"+e.ID+p.path, p.q)
					if err != nil {
						if p.must {
							return nil, err
						}
						notes = append(notes, p.key+" is unavailable; absence is not evidence of zero activity or no polling.")
						continue
					}
					sh, err := shapeFor(ctx, raw, false)
					if err != nil {
						if p.must {
							return nil, err
						}
						notes = append(notes, p.key+" returned unreadable data and was omitted.")
						continue
					}
					if p.must {
						if _, err := entityDetail(sh.value, e.ID); err != nil {
							return nil, err
						}
					} else if sh.value == nil {
						notes = append(notes, p.key+" returned no data.")
						continue
					}
					out[p.key] = trimDiagnosis(p.key, sh.value)
				}
				node, _ := out["node"].(map[string]any)
				name, _ := node["name"].(string)
				return &envelope{Data: out, Scope: entityScope("node", &entity{ID: e.ID, Name: name}), Links: s.nodeLinks(e.ID), Notes: notes,
					Summary: "Health snapshot for " + quote(name) + ". Compare lastSeen and the activity summary with the current time to judge whether it is up."}, nil
			},
			enumConstraint("range", []string{"24h", "168h"}),
			enumConstraint("onAmbiguous", []string{"return_candidates", "ask_user"})),
	}
}

// trimDiagnosis keeps a composite answer small: summaries over series, a few neighbors, the latest telemetry hour.
func trimDiagnosis(key string, v any) any {
	m, ok := v.(map[string]any)
	if !ok {
		return v
	}
	switch key {
	case "node":
		if list, ok := m["neighbors"].([]any); ok && len(list) > 5 {
			m["neighbors"] = list[:5]
			m["neighborsShown"] = 5
		}
	case "activity":
		delete(m, "points")
	case "telemetry":
		if list, ok := m["points"].([]any); ok && len(list) > 0 {
			// Points are hourly buckets: averages over the hour, t is the hour's start.
			m["latestHour"] = list[len(list)-1]
			m["hoursWithReadings"] = len(list)
			delete(m, "points")
		}
	}
	return m
}

func setStr(q url.Values, param, value string) {
	if value != "" {
		q.Set(param, value)
	}
}
