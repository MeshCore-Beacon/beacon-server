// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode"

	"golang.org/x/text/unicode/norm"

	"github.com/MeshCore-Beacon/beacon-server/internal/iatadb"
)

var countryCode = regexp.MustCompile(`^[A-Z]{2}$`)

func searchFold(v string) string {
	return strings.ToLower(strings.Map(func(r rune) rune {
		if unicode.Is(unicode.Mn, r) {
			return -1
		}
		return r
	}, norm.NFD.String(strings.TrimSpace(v))))
}

// rowContains reports whether any of the named string fields contains text, ignoring case.
func rowContains(row map[string]any, text string, keys ...string) bool {
	for _, k := range keys {
		if v, _ := row[k].(string); v != "" && strings.Contains(searchFold(v), text) {
			return true
		}
	}
	return false
}

// maxAreas bounds the area list. A server that imports a full airport catalogue has several hundred.
const maxAreas = 1000

func networkTools() []*tool {
	return []*tool{
		newTool("beacon_get_server_info", "Server info", "Server version, features, units and effective MCP limits.",
			func(ctx context.Context, s *service, a *serverInfoInput) (*envelope, error) {
				raw, err := s.get(ctx, "/info", nil)
				if err != nil {
					return nil, err
				}
				sh, err := shapeFor(ctx, raw, detailed(a.Detail, ""))
				if err != nil {
					return nil, err
				}
				server, ok := sh.value.(map[string]any)
				if !ok {
					return nil, &callError{Code: codeInternal, Message: "Server info returned a missing or malformed object."}
				}
				names := make([]string, 0, len(s.tools))
				for _, t := range s.tools {
					names = append(names, t.name)
				}
				return &envelope{Summary: "Beacon server " + s.version + ", read-only access.", Data: serverInfoOutput{
					Server: server,
					MCP: mcpInfoOutput{
						Access:                 "read-only public data; no accounts, no writes",
						DefaultLimit:           defaultLimit,
						MaxLimit:               maxLimit,
						LookupsPerCall:         callMaxReads,
						CallTimeoutSecs:        int(callDeadline / time.Second),
						RequestsPerMinute:      s.rpmFor(budgetFrom(ctx).caller),
						MaxConcurrent:          s.cfg.MaxConcurrent,
						MaxConcurrentPerClient: s.cfg.MaxConcurrentPerClient,
						ProgressEnabled:        s.cfg.Progress,
						RateLimitUnit:          "HTTP requests plus upstream reads",
						Operations:             len(s.ops),
						Tools:                  names,
						LiveSubscription:       s.subscriptionsOn(),
					},
				}}, nil
			},
			enumConstraint("detail", []string{"concise", "detailed"})),
		newTool("beacon_list_areas", "List areas", "Discover IATA codes, names, geography and regions; filter by country or search.",
			func(ctx context.Context, s *service, a *listAreasInput) (*envelope, error) {
				country, search := strings.ToUpper(a.Country), searchFold(a.Search)
				if country != "" && !countryCode.MatchString(country) {
					return nil, errInvalid("country must be a two-letter ISO code such as CA.")
				}
				scope := map[string]any{}
				if country != "" {
					scope["country"] = country
				}
				if search != "" {
					scope["search"] = search
				}
				out := map[string]any{}
				var notes []string
				for _, key := range []string{"iatas", "regions"} {
					raw, err := s.get(ctx, "/"+key, nil)
					if err != nil {
						return nil, err
					}
					sh, err := shapeFor(ctx, raw, detailed(a.Detail, ""))
					if err != nil {
						return nil, err
					}
					rows, _, err := checkedList(sh.value, false)
					if err != nil {
						return nil, err
					}
					kept := make([]any, 0, len(rows))
					for _, r := range rows {
						row, ok := r.(map[string]any)
						if !ok {
							return nil, &callError{Code: codeInternal, Message: "Area catalogue returned a malformed row."}
						}
						if key == "iatas" {
							code, _ := row["iata"].(string)
							// The airport table ships with the server; an unknown code just has no country.
							if e, ok := iatadb.Lookup(strings.ToUpper(code)); ok {
								row["country"], row["continent"] = e.Country, e.Continent
								row["geographySource"] = "airport_catalogue"
							} else if strings.EqualFold(code, "STO") {
								// Stockholm metropolitan code is not an individual airport.
								row["country"], row["continent"] = "SE", "EU"
								row["geographySource"] = "metropolitan_code"
							}
							if country != "" && row["country"] != country {
								continue
							}
						} else if country != "" {
							// Regions span codes and have no single country.
							continue
						}
						if search != "" && !rowContains(row, search, "iata", "displayName", "slug", "name") {
							continue
						}
						kept = append(kept, row)
					}
					list, page := truncateList(any(kept), maxAreas)
					if page != nil {
						notes = append(notes, "Only the first "+strconv.Itoa(maxAreas)+" of "+strconv.Itoa(len(kept))+" "+key+" are listed. Filter with country or search.")
					}
					out[key] = list
				}
				if count(out["iatas"])+count(out["regions"]) == 0 {
					return &envelope{Status: "not_found", Scope: scope, Summary: "No area matches. Call beacon_list_areas without filters to see them all."}, nil
				}
				return &envelope{Data: out, Scope: scope, Notes: notes,
					Summary: strconv.Itoa(count(out["iatas"])) + " IATA area(s) and " + strconv.Itoa(count(out["regions"])) + " region(s). country and continent describe the code's reference geography, not where traffic was heard."}, nil
			},
			enumConstraint("detail", []string{"concise", "detailed"})),
		newTool("beacon_get_network_overview", "Network overview", "24 rolled hours of activity, historical node types and payload mix. Separate snapshots.",
			func(ctx context.Context, s *service, a *getNetworkOverviewInput) (*envelope, error) {
				q, scope := url.Values{}, map[string]any{}
				if err := area(a.IATA, a.Region, q, scope); err != nil {
					return nil, err
				}
				if err := s.validateAreaQuery(ctx, q); err != nil {
					return nil, err
				}
				out := map[string]any{}
				for _, part := range [][2]string{{"overview", "/stats/overview"}, {"nodeTypes", "/stats/node-types"}, {"payloadTypes", "/stats/payload-breakdown"}} {
					readQuery := q
					if part[0] == "payloadTypes" {
						// Align the lower bound. REST has no upper-bound parameter.
						overview, _ := out["overview"].(map[string]any)
						readQuery = cloneQuery(q)
						if err := pinPayloadStart(readQuery, overview); err != nil {
							return nil, err
						}
					}
					raw, err := s.get(ctx, part[1], readQuery)
					if err != nil {
						return nil, err
					}
					sh, err := shapeFor(ctx, raw, detailed(a.Detail, ""))
					if err != nil {
						return nil, err
					}
					out[part[0]] = sh.value
				}
				overview, _ := out["overview"].(map[string]any)
				summary := fmt.Sprintf("Last 24 requested rolled hours; %d hours included. Packet counts sum hourly distinct hashes; observations count each hearing. Node types use historical area associations.", int(jsonNum(overview["windowHours"])))
				addOverviewQuality(out)
				notes := []string{"Payload breakdown starts at overview.since, but the existing REST API exposes no upper bound. These are separate reads, not a consistent snapshot. Node types have no time filter."}
				if quality, ok := out["quality"].(map[string]any); ok && quality["payloadTotalMatchesOverview"] == false {
					notes = append(notes, "Payload observation total differs from overview; do not treat these as one consistent snapshot.")
				}
				return &envelope{Data: out, Scope: scope, Summary: summary, Notes: notes}, nil
			},
			enumConstraint("detail", []string{"concise", "detailed"})),
		newTool("beacon_get_rankings", "Rankings", "Rank nodes, observers, chat senders, advertisers or clock drift by metric.",
			func(ctx context.Context, s *service, a *getRankingsInput) (*envelope, error) {
				q, scope := url.Values{"limit": {strconv.Itoa(valueOr(a.Limit, defaultLimit))}}, map[string]any{"metric": a.Metric}
				if err := area(a.IATA, a.Region, q, scope); err != nil {
					return nil, err
				}
				path := map[string]string{
					"nodes": "/stats/top-nodes", "observers": "/stats/top-observers", "talkers": "/stats/top-talkers",
					"advertisers_flood": "/stats/top-advertisers", "advertisers_direct": "/stats/top-advertisers",
					"clock_drift": "/stats/clock-drift",
				}[a.Metric]
				switch a.Metric {
				case "advertisers_flood":
					q.Set("sort", "flood")
				case "advertisers_direct":
					q.Set("sort", "direct")
				}
				if a.Metric != "clock_drift" {
					if err := window(a.Since, "", q, scope, 0, false); err != nil {
						return nil, err
					}
				} else if a.Since != "" {
					return nil, errInvalid("clock_drift takes no time window.")
				}
				if err := s.validateAreaQuery(ctx, q); err != nil {
					return nil, err
				}
				raw, err := s.get(ctx, path, q)
				if err != nil {
					return nil, err
				}
				return respondList(raw, listOptions{Limit: a.Limit, Detail: a.Detail}, scope, "row(s)")
			},
			enumConstraint("metric", []string{"nodes", "observers", "talkers", "advertisers_flood", "advertisers_direct", "clock_drift"}),
			intConstraint("limit", 1, maxLimit),
			enumConstraint("detail", []string{"concise", "detailed"})),
		newTool("beacon_get_stats_series", "Activity over time", "Hourly or UTC daily network activity; whole hours, roughly 90 days of retained rollups.",
			func(ctx context.Context, s *service, a *getStatsSeriesInput) (*envelope, error) {
				return statWindow(ctx, s, statsWindowOptions{IATA: a.IATA, Region: a.Region, Since: a.Since, Until: a.Until, Detailed: detailed(a.Detail, ""), Interval: a.Interval, IncludeSeries: a.IncludeSeries}, "/stats/series", "Hourly activity.")
			},
			enumConstraint("detail", []string{"concise", "detailed"}),
			enumConstraint("interval", []string{"1h", "24h"})),
		newTool("beacon_get_reception_stats", "Reception statistics", "Signal: SNR/RSSI distributions and hourly trends. Paths: hop counts and hash widths.",
			func(ctx context.Context, s *service, a *getReceptionStatsInput) (*envelope, error) {
				return statWindow(ctx, s, statsWindowOptions{IATA: a.IATA, Region: a.Region, Since: a.Since, Until: a.Until, Detailed: detailed(a.Detail, "")}, "/stats/"+a.Kind, "Reception statistics ("+a.Kind+").")
			},
			enumConstraint("kind", []string{"signal", "paths"}),
			enumConstraint("detail", []string{"concise", "detailed"})),
		newTool("beacon_get_network_breakdown", "Network breakdown", "Counts by payload, node type, radio preset, scope or hourly IATA observations.",
			func(ctx context.Context, s *service, a *getNetworkBreakdownInput) (*envelope, error) {
				q, scope := url.Values{}, map[string]any{"by": a.By}
				if err := area(a.IATA, a.Region, q, scope); err != nil {
					return nil, err
				}
				by := a.By
				if by != "scope" && (a.IncludeEmpty != nil || a.IncludeHourly != nil || a.Sort != "") {
					return nil, errInvalid("includeEmpty, includeHourly and sort are for scope breakdown only.")
				}
				path := map[string]string{
					"payload_type": "/stats/payload-breakdown", "node_type": "/stats/node-types", "radio_preset": "/stats/radio-presets",
					"scope": "/stats/scopes", "hourly_observations": "/stats/observations",
				}[by]
				if by == "node_type" || by == "radio_preset" {
					if a.Since != "" {
						return nil, errInvalid("%s takes no time window.", by)
					}
				} else if err := window(a.Since, "", q, scope, 0, false); err != nil {
					return nil, err
				}
				if err := s.validateAreaQuery(ctx, q); err != nil {
					return nil, err
				}
				scope["effectiveQuery"] = q
				raw, err := s.get(ctx, path, q)
				if err != nil {
					return nil, err
				}
				if a.Limit == nil {
					a.Limit = ptr(maxLimit)
				}
				if by == "scope" {
					return scopeBreakdown(raw, a, scope)
				}
				return respondList(raw, listOptions{Limit: a.Limit, Detail: a.Detail}, scope, "row(s)")
			},
			enumConstraint("by", []string{"payload_type", "node_type", "radio_preset", "scope", "hourly_observations"}),
			intConstraint("limit", 1, maxLimit),
			enumConstraint("detail", []string{"concise", "detailed"}),
			enumConstraint("sort", []string{"packetCount", "name"})),
		newTool("beacon_compare_observers", "Compare two observers", "Compare flood packets heard by both observers, or missed by either, in the same window.",
			func(ctx context.Context, s *service, a *compareObserversInput) (*envelope, error) {
				q, scope := url.Values{}, map[string]any{}
				if err := area(a.IATA, a.Region, q, scope); err != nil {
					return nil, err
				}
				if err := window(a.Since, a.Until, q, scope, 24*time.Hour, true); err != nil {
					return nil, err
				}
				if err := s.validateAreaQuery(ctx, q); err != nil {
					return nil, err
				}
				for _, side := range []string{"observerA", "observerB"} {
					e, env, err := s.resolveObserver(ctx, map[string]string{"observerA": a.ObserverA, "observerB": a.ObserverB}[side], nil)
					if e == nil {
						return choiceWithResolved(env, side, scope), err
					}
					q.Set(side, e.ID)
					scope[side] = e.ID
				}
				if scope["observerA"] == scope["observerB"] {
					return nil, errInvalid("observerA and observerB must be distinct.")
				}
				scope["effectiveQuery"] = q
				raw, err := s.get(ctx, "/stats/observer-comparison", q)
				if err != nil {
					return nil, err
				}
				return respondOne(raw, detailed(a.Detail, ""), scope, "Observer comparison. A packet one side missed says nothing about why.")
			},
			enumConstraint("detail", []string{"concise", "detailed"}),
			enumConstraint("onAmbiguous", []string{"return_candidates", "ask_user"})),
	}
}

// statWindow answers the stats reads that need both ends of a time window; since defaults to 24h ago.
func cloneQuery(q url.Values) url.Values {
	copy := make(url.Values, len(q))
	for k, values := range q {
		copy[k] = append([]string(nil), values...)
	}
	return copy
}

type statsWindowOptions struct {
	IATA, Region, Since, Until string
	Detailed                   bool
	Interval                   string
	IncludeSeries              *bool
}

func statWindow(ctx context.Context, s *service, a statsWindowOptions, path, summary string) (*envelope, error) {
	q, scope := url.Values{}, map[string]any{}
	if err := area(a.IATA, a.Region, q, scope); err != nil {
		return nil, err
	}
	if err := window(a.Since, a.Until, q, scope, 24*time.Hour, true); err != nil {
		return nil, err
	}
	if err := s.validateAreaQuery(ctx, q); err != nil {
		return nil, err
	}
	scope["effectiveQuery"] = q
	raw, err := s.get(ctx, path, q)
	if err != nil {
		return nil, err
	}
	env, err := respondOne(raw, a.Detailed, scope, summary)
	if err != nil {
		return nil, err
	}
	if path == "/stats/series" {
		addSeriesCoverage(env)
		if err := compactStatsSeries(env, a.Interval, a.IncludeSeries); err != nil {
			return nil, err
		}
	}
	return env, nil
}

// scopeBreakdown prioritizes traffic before limiting the result; inventory mode can retain empty scopes.
func scopeBreakdown(raw []byte, a *getNetworkBreakdownInput, scope map[string]any) (*envelope, error) {
	sh, err := shape(raw, detailed(a.Detail, ""))
	if err != nil {
		return nil, err
	}
	rows, ok := sh.value.([]any)
	if !ok {
		return nil, &callError{Code: codeInternal, Message: "Scope breakdown returned an invalid inventory."}
	}
	empty, _ := optionalBool(a.IncludeEmpty)
	hourly, _ := optionalBool(a.IncludeHourly)
	order := a.Sort
	if order == "" {
		order = "packetCount"
	}
	kept := make([]any, 0, len(rows))
	counts := map[string]int64{}
	for _, v := range rows {
		row, ok := v.(map[string]any)
		name, _ := row["name"].(string)
		number, _ := row["packetCount"].(json.Number)
		n, err := number.Int64()
		_, duplicate := counts[name]
		if !ok || name == "" || err != nil || n < 0 || duplicate {
			return nil, &callError{Code: codeInternal, Message: "Scope breakdown returned an invalid or duplicate scope row."}
		}
		counts[name] = n
		if !empty && n == 0 {
			continue
		}
		if !hourly {
			delete(row, "hourly")
		}
		kept = append(kept, row)
	}
	sort.SliceStable(kept, func(i, j int) bool {
		x, y := kept[i].(map[string]any), kept[j].(map[string]any)
		xn, _ := x["name"].(string)
		yn, _ := y["name"].(string)
		if order == "packetCount" && counts[xn] != counts[yn] {
			return counts[xn] > counts[yn]
		}
		return xn < yn
	})
	data, page := truncateList(kept, valueOr(a.Limit, defaultLimit))
	n, total := count(data), len(kept)
	if page == nil {
		page = &pageInfo{ReturnedCount: &n}
	}
	// The scopes endpoint returns its whole matching inventory before our filter.
	page.TotalCount = &total
	scope["includeEmpty"], scope["includeHourly"], scope["sort"], scope["limit"] = empty, hourly, order, valueOr(a.Limit, defaultLimit)
	env := &envelope{Data: data, Page: page, Scope: scope, Summary: fmt.Sprintf("%d scope(s) of %d matching scopes. Packet counts are observed traffic, not geographic coverage.", n, total)}
	if page.Truncated {
		env.Summary += " Result truncated; increase the limit or narrow the area."
	}
	env.Notes = sh.appendNotes(env.Notes)
	return env, nil
}

// serverInfoOutput is the data of beacon_get_server_info.
type serverInfoOutput struct {
	Server map[string]any `json:"server"`
	MCP    mcpInfoOutput  `json:"mcp"`
}

type mcpInfoOutput struct {
	Access                 string   `json:"access"`
	DefaultLimit           int      `json:"defaultLimit"`
	MaxLimit               int      `json:"maxLimit"`
	LookupsPerCall         int      `json:"lookupsPerCall"`
	CallTimeoutSecs        int      `json:"callTimeoutSecs"`
	RequestsPerMinute      int      `json:"requestsPerMinute"`
	MaxConcurrent          int      `json:"maxConcurrent"`
	MaxConcurrentPerClient int      `json:"maxConcurrentPerClient"`
	ProgressEnabled        bool     `json:"progressEnabled"`
	RateLimitUnit          string   `json:"rateLimitUnit"`
	Operations             int      `json:"operations"`
	Tools                  []string `json:"tools"`
	LiveSubscription       bool     `json:"liveSubscription"`
}
