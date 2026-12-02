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
func nodeFor(ctx context.Context, s *service, a args) (*entity, *envelope, error) {
	q := url.Values{}
	if err := area(a, q, map[string]any{}); err != nil {
		return nil, nil, err
	}
	e, env, err := s.resolveNode(ctx, a.str("node"), q)
	return e, choice(env, "node"), err
}

func observerFor(ctx context.Context, s *service, a args) (*entity, *envelope, error) {
	q := url.Values{}
	if err := area(a, q, map[string]any{}); err != nil {
		return nil, nil, err
	}
	e, env, err := s.resolveObserver(ctx, a.str("observer"), q)
	return e, choice(env, "observer"), err
}

// choice records which argument an ambiguous answer belongs to.
func choice(env *envelope, argName string) *envelope {
	if env != nil && env.Status == "ambiguous" {
		env.choiceArg = argName
	}
	return env
}

func entityScope(kind string, e *entity) map[string]any {
	scope := map[string]any{kind + "Id": e.ID}
	if e.Name != "" {
		scope[kind+"Name"] = e.Name
	}
	return scope
}

func (s *service) nodeLinks(id string) map[string]any {
	if s.webURL == "" {
		return nil
	}
	return map[string]any{"web": s.webURL + "/?node=" + url.QueryEscape(id)}
}

func (s *service) packetLinks(hash string) map[string]any {
	if s.webURL == "" {
		return nil
	}
	return map[string]any{"web": s.webURL + "/?hash=" + url.QueryEscape(hash) + "&analyze=1"}
}

var nodeArgs = with(areaArgs, argNode, argDetail)
var observerArgs = with(areaArgs, argObserver, argDetail)

func entityTools() []*tool {
	return []*tool{
		{
			name: "beacon_find_entity", title: "Find a node or observer",
			desc: "Look up nodes or observers by name, UUID or public key and get their IDs. Use this when the user names something and you need to know which one, or whether it exists. Returns up to 5 matches of each kind.",
			args: with(areaArgs,
				arg{name: "query", kind: "string", required: true, desc: "Name (partial is fine), UUID, or public key or key prefix."},
				arg{name: "kind", kind: "string", enum: []string{"any", "node", "observer"}, desc: "What to look for. Default any."}),
			run: func(ctx context.Context, s *service, a args) (*envelope, error) {
				q, scope := url.Values{}, map[string]any{"query": a.str("query")}
				if err := area(a, q, scope); err != nil {
					return nil, err
				}
				kind := a.str("kind")
				out := map[string]any{}
				total := 0
				if id := a.str("query"); uuidSpec.MatchString(id) {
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
						sh, err := shape(raw, false)
						if err != nil {
							return nil, err
						}
						m, _ := sh.value.(map[string]any)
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
					}
					out[label] = list
					total += len(list)
				}
				if kind != "observer" {
					e, env, err := s.resolveNode(ctx, a.str("query"), q)
					if err != nil {
						return nil, err
					}
					collect("nodes", e, env)
				}
				if kind != "node" {
					e, env, err := s.resolveObserver(ctx, a.str("query"), q)
					if err != nil {
						return nil, err
					}
					collect("observers", e, env)
				}
				if total == 0 {
					return &envelope{Status: "not_found", Scope: scope, Summary: "Nothing matches " + quote(a.str("query")) + "."}, nil
				}
				return &envelope{Data: out, Scope: scope, Notes: []string{untrustedNote},
					Summary: strconv.Itoa(total) + " match(es). Pass an id to the other tools."}, nil
			},
		},
		{
			name: "beacon_search_nodes", title: "Search nodes",
			desc: "List nodes with filters: area, type, name, scope or poller role. Use it to browse or count nodes in an area. For one known node use beacon_get_node.",
			args: with(areaArgs,
				arg{name: "name", kind: "string", desc: "Partial, case-insensitive name."},
				arg{name: "type", kind: "string", enum: []string{"companion", "repeater", "room_server", "sensor"}, desc: "Node type."},
				arg{name: "scope", kind: "string", desc: "Transport scope name, e.g. #bc."},
				arg{name: "poller", kind: "boolean", desc: "true for nodes that poll others, false for the rest."},
				arg{name: "sort", kind: "string", enum: []string{"lastSeen", "name", "type", "neighbors"}, desc: "Order. Default lastSeen, newest first."},
				arg{name: "order", kind: "string", enum: []string{"asc", "desc"}, desc: "Direction."},
				argLimit, argCursor, argDetail),
			run: func(ctx context.Context, s *service, a args) (*envelope, error) {
				q, scope := url.Values{"limit": {strconv.Itoa(a.limit())}}, map[string]any{}
				if err := area(a, q, scope); err != nil {
					return nil, err
				}
				if err := applyCursor(a, q); err != nil {
					return nil, err
				}
				setStr(a, q, "name", "name")
				setStr(a, q, "type", "typeName")
				setStr(a, q, "scope", "scope")
				setStr(a, q, "sort", "sort")
				setStr(a, q, "order", "order")
				if v, ok := a.boolean("poller"); ok {
					q.Set("poller", strconv.FormatBool(v))
				}
				raw, err := s.get(ctx, "/nodes", q)
				if err != nil {
					return nil, err
				}
				return respondList(raw, a, scope, "node(s)")
			},
		},
		{
			name: "beacon_get_node", title: "Get a node",
			desc: "One node's details: identity, type, location, last seen, clock state, neighbors and who polls it. Start here for any question about a specific node.",
			args: with(nodeArgs, arg{name: "neighborLimit", kind: "integer", min: 0, max: 50, desc: "Neighbors to include, 0-50. Default 10."}),
			run: func(ctx context.Context, s *service, a args) (*envelope, error) {
				e, env, err := nodeFor(ctx, s, a)
				if e == nil {
					return env, err
				}
				raw, err := s.get(ctx, "/nodes/"+e.ID, nil)
				if err != nil {
					return nil, err
				}
				sh, err := shape(raw, a.detailed())
				if err != nil {
					return nil, err
				}
				node, _ := sh.value.(map[string]any)
				notes := []string{untrustedNote}
				if list, ok := node["neighbors"].([]any); ok {
					if max := a.integer("neighborLimit", 10); len(list) > max {
						node["neighbors"] = list[:max]
						notes = append(notes, strconv.Itoa(len(list))+" neighbors are known; only the first "+strconv.Itoa(max)+" are shown.")
					}
				}
				if polling, err := s.get(ctx, "/nodes/"+e.ID+"/polling", nil); err == nil {
					if p, err := shape(polling, a.detailed()); err == nil {
						node["polling"] = p.value
					}
				}
				name, _ := node["name"].(string)
				return &envelope{Data: node, Scope: entityScope("node", &entity{ID: e.ID, Name: name}),
					Links: s.nodeLinks(e.ID), Notes: notes, Summary: "Node " + quote(name) + "."}, nil
			},
		},
		{
			name: "beacon_get_node_activity", title: "Node activity history",
			desc: "Hourly counts of how often packets a node originated were heard, over a trailing window. Use it to see whether a node is active, when it went quiet, or how busy it is.",
			args: with(nodeArgs, arg{name: "range", kind: "string", desc: "Trailing window from 1h to 720h, e.g. 24h or 168h. Default 24h."}),
			run: func(ctx context.Context, s *service, a args) (*envelope, error) {
				e, env, err := nodeFor(ctx, s, a)
				if e == nil {
					return env, err
				}
				q := url.Values{}
				setStr(a, q, "range", "range")
				raw, err := s.get(ctx, "/nodes/"+e.ID+"/activity", q)
				if err != nil {
					return nil, err
				}
				return respondOne(raw, a, entityScope("node", e), "Hourly originated activity.")
			},
		},
		{
			name: "beacon_get_node_telemetry", title: "Node telemetry history",
			desc: "A polled node's battery, temperature, uptime and sensor readings over time. Only nodes an observer polls have this; check polling in beacon_get_node first. Missing values were not reported and are not zero.",
			args: with(nodeArgs,
				arg{name: "range", kind: "string", enum: []string{"24h", "72h", "168h", "720h"}, desc: "Window. Default 168h."},
				arg{name: "interval", kind: "string", enum: []string{"1h", "6h", "24h"}, desc: "Bucket size. Defaults to fit the range."},
				arg{name: "includeUntrusted", kind: "boolean", desc: "Also include readings from observers with no advert evidence for the node."},
				arg{name: "metric", kind: "string", desc: "Return only this field, e.g. batteryMv, temperatureC or a sensor field such as humidityPct."},
				arg{name: "sensorChannel", kind: "integer", min: 1, max: 255, desc: "Return only this sensor channel."}),
			run: func(ctx context.Context, s *service, a args) (*envelope, error) {
				e, env, err := nodeFor(ctx, s, a)
				if e == nil {
					return env, err
				}
				q := url.Values{}
				setStr(a, q, "range", "range")
				setStr(a, q, "interval", "interval")
				if v, _ := a.boolean("includeUntrusted"); v {
					q.Set("include", "untrusted")
				}
				metric := a.str("metric")
				if metric != "" && !fieldName.MatchString(metric) {
					return nil, errInvalid("metric must be a field name such as batteryMv or humidityPct.")
				}
				raw, err := s.get(ctx, "/nodes/"+e.ID+"/telemetry", q)
				if err != nil {
					return nil, err
				}
				env, err = respondOne(raw, a, entityScope("node", e), "Telemetry history.")
				if err != nil || (metric == "" && !a.has("sensorChannel")) {
					return env, err
				}
				data, found := pickTelemetry(env.Data, metric, a.integer("sensorChannel", 0))
				env.Data = data
				if metric != "" {
					env.Scope["metric"] = metric
				}
				if a.has("sensorChannel") {
					env.Scope["sensorChannel"] = a.integer("sensorChannel", 0)
				}
				if !found {
					env.Notes = append(env.Notes, "No reading in this window carried that field or channel. That means not reported, not zero.")
				}
				return env, nil
			},
		},
		{
			name: "beacon_list_node_packets", title: "Packets from a node",
			desc: "Recent packet observations that originated from a node, newest first: which observers heard its packets and when.",
			args: with(nodeArgs, argLimit, argCursor),
			run: func(ctx context.Context, s *service, a args) (*envelope, error) {
				e, env, err := nodeFor(ctx, s, a)
				if e == nil {
					return env, err
				}
				q := url.Values{"limit": {strconv.Itoa(a.limit())}}
				if err := applyCursor(a, q); err != nil {
					return nil, err
				}
				raw, err := s.get(ctx, "/nodes/"+e.ID+"/observations", q)
				if err != nil {
					return nil, err
				}
				return respondList(raw, a, entityScope("node", e), "observation(s)")
			},
		},
		{
			name: "beacon_get_polling_status", title: "Polling status of a node",
			desc: "Who polls a node for telemetry (assigned poller, standbys, foreign pollers) and, if the node is itself a poller, what it polls. This only reads status; it never triggers a poll.",
			args: nodeArgs,
			run: func(ctx context.Context, s *service, a args) (*envelope, error) {
				e, env, err := nodeFor(ctx, s, a)
				if e == nil {
					return env, err
				}
				out := map[string]any{}
				for key, path := range map[string]string{"polledBy": "/polling", "polls": "/poller"} {
					raw, err := s.get(ctx, "/nodes/"+e.ID+path, nil)
					if err != nil {
						return nil, err
					}
					sh, err := shape(raw, a.detailed())
					if err != nil {
						return nil, err
					}
					out[key] = sh.value
				}
				return &envelope{Data: out, Scope: entityScope("node", e), Notes: []string{untrustedNote},
					Summary: "Polling status. polled=true means a reading was stored at some point, not that polling works now."}, nil
			},
		},
		{
			name: "beacon_list_latest_telemetry", title: "Latest telemetry of polled nodes",
			desc: "The most recent battery and temperature reading of every polled node in an area. Use it to find low batteries or to see which nodes report telemetry.",
			args: with(areaArgs, argLimit, argDetail),
			run: func(ctx context.Context, s *service, a args) (*envelope, error) {
				q, scope := url.Values{}, map[string]any{}
				if err := area(a, q, scope); err != nil {
					return nil, err
				}
				raw, err := s.get(ctx, "/nodes/telemetry/latest", q)
				if err != nil {
					return nil, err
				}
				sh, err := shape(raw, a.detailed())
				if err != nil {
					return nil, err
				}
				m, _ := sh.value.(map[string]any)
				items, page := truncateList(m["items"], a.limit())
				env := &envelope{Data: items, Page: page, Scope: scope, Notes: []string{untrustedNote},
					Summary: strconv.Itoa(count(items)) + " polled node(s)."}
				if page != nil {
					env.Summary = strconv.Itoa(count(m["items"])) + " polled node(s); showing the first " + strconv.Itoa(a.limit()) + ". Narrow the area to see the rest."
				}
				return env, nil
			},
		},
		{
			name: "beacon_search_observers", title: "Search observers",
			desc: "List observers with filters: area, status, type, broker, name or scope. Use it to see which observers cover an area and whether they are online. Status is as last reported, not a live check.",
			args: with(areaArgs,
				arg{name: "name", kind: "string", desc: "Partial, case-insensitive display name."},
				arg{name: "status", kind: "string", enum: []string{"online", "offline"}, desc: "Reported status."},
				arg{name: "type", kind: "string", desc: "Observer software type, e.g. meshcoretomqtt."},
				arg{name: "broker", kind: "string", desc: "MQTT broker name."},
				arg{name: "scope", kind: "string", desc: "Transport scope name, e.g. #bc."},
				argLimit, argCursor, argDetail),
			run: func(ctx context.Context, s *service, a args) (*envelope, error) {
				q, scope := url.Values{"limit": {strconv.Itoa(a.limit())}}, map[string]any{}
				if err := area(a, q, scope); err != nil {
					return nil, err
				}
				if err := applyCursor(a, q); err != nil {
					return nil, err
				}
				for _, n := range []string{"name", "status", "type", "broker", "scope"} {
					setStr(a, q, n, n)
				}
				raw, err := s.get(ctx, "/observers", q)
				if err != nil {
					return nil, err
				}
				return respondList(raw, a, scope, "observer(s)")
			},
		},
		{
			name: "beacon_get_observer", title: "Get an observer",
			desc: "One observer's details: identity, area, status, radio settings, firmware, brokers, battery and uptime. Start here for any question about a specific observer.",
			args: observerArgs,
			run: func(ctx context.Context, s *service, a args) (*envelope, error) {
				e, env, err := observerFor(ctx, s, a)
				if e == nil {
					return env, err
				}
				raw, err := s.get(ctx, "/observers/"+e.ID, nil)
				if err != nil {
					return nil, err
				}
				return respondOne(raw, a, entityScope("observer", e), "Observer details. status is as last reported.")
			},
		},
		{
			name: "beacon_get_observer_activity", title: "Observer activity history",
			desc: "How many packets an observer heard over time, in buckets. Use it to spot outages or compare busy and quiet periods.",
			args: with(observerArgs,
				arg{name: "range", kind: "string", desc: "Trailing window up to 720h, e.g. 24h. Default 24h. At most 48h when interval is under 1h."},
				arg{name: "interval", kind: "string", enum: []string{"5m", "15m", "1h", "6h", "24h"}, desc: "Bucket size. Default 15m."},
				argUntil),
			run: func(ctx context.Context, s *service, a args) (*envelope, error) {
				e, env, err := observerFor(ctx, s, a)
				if e == nil {
					return env, err
				}
				q := url.Values{}
				setStr(a, q, "range", "range")
				setStr(a, q, "interval", "interval")
				if v := a.str("until"); v != "" {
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
				return respondOne(raw, a, entityScope("observer", e), "Heard-activity history.")
			},
		},
		{
			name: "beacon_get_observer_telemetry", title: "Observer telemetry history",
			desc: "An observer's own status history: battery, uptime, airtime and noise floor snapshots. The values come from the device and can be partial or stale.",
			args: with(observerArgs,
				arg{name: "range", kind: "string", desc: "Trailing window, e.g. 24h or 168h. Default 24h."},
				arg{name: "interval", kind: "string", enum: []string{"1h", "6h", "24h"}, desc: "1h (default) returns stored snapshots; 6h and 24h return buckets."}),
			run: func(ctx context.Context, s *service, a args) (*envelope, error) {
				e, env, err := observerFor(ctx, s, a)
				if e == nil {
					return env, err
				}
				q := url.Values{}
				setStr(a, q, "range", "range")
				setStr(a, q, "interval", "interval")
				raw, err := s.get(ctx, "/observers/"+e.ID+"/telemetry", q)
				if err != nil {
					return nil, err
				}
				sh, err := shape(raw, a.detailed())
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
		},
		{
			name: "beacon_diagnose_node", title: "Diagnose a node",
			desc: "A health check for one node in a single call: details, last 24h or 7d of originated activity, polling status and its most recent hour of telemetry (an hourly average, not a single reading). Use it when asked how a node is doing or why it seems down.",
			args: with(areaArgs, argNode, arg{name: "range", kind: "string", enum: []string{"24h", "168h"}, desc: "Activity window. Default 24h."}),
			run: func(ctx context.Context, s *service, a args) (*envelope, error) {
				e, env, err := nodeFor(ctx, s, a)
				if e == nil {
					return env, err
				}
				out := map[string]any{}
				notes := []string{untrustedNote}
				rng := a.str("range")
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
						notes = append(notes, p.key+" is unavailable: "+err.Error())
						continue
					}
					sh, err := shape(raw, false)
					if err != nil {
						continue
					}
					out[p.key] = trimDiagnosis(p.key, sh.value)
				}
				node, _ := out["node"].(map[string]any)
				name, _ := node["name"].(string)
				return &envelope{Data: out, Scope: entityScope("node", &entity{ID: e.ID, Name: name}), Links: s.nodeLinks(e.ID), Notes: notes,
					Summary: "Health snapshot for " + quote(name) + ". Compare lastSeen and the activity summary with the current time to judge whether it is up."}, nil
			},
		},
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

func setStr(a args, q url.Values, argName, param string) {
	if v := a.str(argName); v != "" {
		q.Set(param, v)
	}
}
