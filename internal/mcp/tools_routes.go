// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/MeshCore-Beacon/beacon-server/internal/api"
)

func (s *service) addRouteTools() {
	addTool(s, "beacon_search_routes", "Search routes",
		"Known multi-hop routes in an area. Without from and to it lists saved routes. With both, it finds route segments from one hop hash to another. Hops are short hash prefixes that several nodes can share, and a saved route shows what was heard, not what works now.",
		s.searchRoutes)
	addTool(s, "beacon_get_route_evidence", "Route evidence",
		"The stored reports behind one saved route: which packets followed that exact hop sequence, when, and which observers heard them. Take iata and pathKey from a beacon_search_routes row.",
		s.getRouteEvidence)
	addTool(s, "beacon_analyze_area_links", "Links between two groups of areas",
		"Which repeaters carry traffic between two groups of areas, e.g. across a mountain range. both_ways (default) covers all flood traffic: crossing points, last hops before them, bridges and every repeater seen; shareOf says what each share is a share of. Only hops whose hash names one repeater count, often a third. one_way covers adverts sent in areaA and heard in areaB: each relay's share and place on the path (0 by the sender, 1 by the observer). It shows what carried traffic, not what would work if a relay failed.",
		s.analyzeAreaLinks)
	addTool(s, "beacon_get_repeater_reach", "How far a repeater's packets get",
		"How far packets relayed first by a repeater get: where flood packets whose first hop is that repeater were heard and after how many hops (it is hop 1), with areas, the farthest placed observer in each compass direction and a hop histogram. A packet counts only at a hash size where no relay within 300 km shares the repeater's hash (hashSizesUsed), so this is where such packets were heard, not all it can reach. Distances are straight lines to observers.",
		s.repeaterReach)
}

type searchRoutesInput struct {
	IATA      string `json:"iata" jsonschema:"IATA code, or several separated by commas. Cross-area search needs at least two."`
	From      string `json:"from,omitempty" blank:"no" jsonschema:"Source hop hash prefix, 1-4 bytes in hex (2-8 characters)."`
	To        string `json:"to,omitempty" blank:"no" jsonschema:"Destination hop hash prefix, 1-4 bytes in hex."`
	CrossArea bool   `json:"crossArea,omitempty" jsonschema:"With from and to: search routes that cross between the given IATA areas."`
	Direction string `json:"direction,omitempty" enum:"out,in,either" jsonschema:"With from and to: out (default) is from to to, in is the reverse, either searches both."`
	HopCount  int    `json:"hopCount,omitempty" min:"1" max:"64" jsonschema:"Listing only: exact number of hops."`
	limitInput
	detailInput
}

func (s *service) searchRoutes(ctx context.Context, in searchRoutesInput) (*envelope, error) {
	between := in.From != ""
	if between != (in.To != "") {
		return nil, errInvalid("Give both from and to, or neither.")
	}
	err := refuse("a search between two hops", option{"hopCount", in.HopCount != 0})
	if !between {
		err = refuse("a list of saved routes, without from and to", option{"crossArea", in.CrossArea}, option{"direction", in.Direction != ""})
	}
	if err != nil {
		return nil, err
	}
	q, err := s.inArea(ctx, areaInput{IATA: &in.IATA})
	if err != nil {
		return nil, err
	}
	if !between {
		q.number("hopCount", in.HopCount)
		return s.cut(ctx, "/routes", q, in.limit(), in.detailed(), "route(s)")
	}
	q.scope["from"], q.scope["to"] = in.From, in.To
	path, from, to := "/routes/search", "from", "to"
	if in.CrossArea {
		path, from, to = "/routes/cross", "fromHash", "toHash"
	}
	forward, reverse := &query{params: maps.Clone(q.params), scope: q.scope}, &query{params: maps.Clone(q.params), scope: q.scope}
	forward.text(from, in.From)
	forward.text(to, in.To)
	reverse.text(from, in.To)
	reverse.text(to, in.From)
	direction := cmp.Or(in.Direction, "out")
	if direction == "out" {
		return s.list(ctx, path, forward, in.limit(), in.detailed(), "route(s)")
	}
	q.scope["direction"] = direction
	data, total := map[string]any{}, 0
	var page *pageInfo
	quality := map[string]any{} // which directions were cut
	for _, way := range []struct {
		name string
		q    *query
	}{{"out", forward}, {"in", reverse}} {
		if direction != "either" && direction != way.name {
			continue
		}
		found, err := s.list(ctx, path, way.q, in.limit(), in.detailed(), "")
		if err != nil {
			return nil, err
		}
		data[way.name] = found.Data
		total += count(found.Data)
		if found.Page != nil {
			page, quality[way.name] = &pageInfo{Truncated: true}, map[string]any{"truncated": true, "total": found.Page.Total, "returned": found.Page.Returned}
		}
	}
	return &envelope{Data: data, Scope: q.scope, Page: page, Quality: quality, Notes: []string{untrustedNote},
		Summary: strconv.Itoa(total) + " route(s). out is from to to, in is the reverse."}, nil
}

type routeEvidenceInput struct {
	IATA    string `json:"iata" jsonschema:"The route's IATA code."`
	PathKey string `json:"pathKey" jsonschema:"The route's pathKey (32 hex characters)."`
	Range   string `json:"range,omitempty" jsonschema:"Trailing window up to 720h, e.g. 24h (default). Not together with since and until. A cursor keeps the window of its first page; sent with one, range, since and until are not applied."`
	sinceInput
	untilInput
	limitInput
	cursorInput
	detailInput
}

func (s *service) getRouteEvidence(ctx context.Context, in routeEvidenceInput) (*envelope, error) {
	iata, key := strings.ToUpper(in.IATA), strings.ToLower(in.PathKey)
	if !iataCode.MatchString(iata) || !hexSpec.MatchString(key) || len(key) != 32 {
		return nil, errInvalid("iata must be an IATA code and pathKey 32 hex characters, both from a beacon_search_routes row.")
	}
	windowed := in.Since+in.Until != ""
	if in.Range != "" && windowed {
		return nil, errInvalid("Give range, or since and until, not both.")
	}
	q := newQuery()
	q.scope["iata"], q.scope["pathKey"] = iata, key
	if err := q.page(in.limit(), in.Cursor); err != nil {
		return nil, err
	}
	// A cursor carries the window of the first page, and the read refuses a second one. Callers may still repeat
	// theirs; the answer then says that it was not applied.
	if in.Cursor == "" {
		q.text("range", in.Range)
		if windowed {
			if err := q.window(in.Since, in.Until, 24*time.Hour, true); err != nil {
				return nil, err
			}
		}
	}
	raw, err := s.get(ctx, "/routes/"+iata+"/"+key+"/observations", q.params)
	if err != nil {
		return nil, err
	}
	var window struct {
		Start int64 `json:"windowStart"`
		End   int64 `json:"windowEnd"`
	}
	if err := decode(raw, &window); err != nil {
		return nil, err
	}
	sh, err := shape(raw, in.detailed())
	if err != nil {
		return nil, err
	}
	q.covered(span{window.Start, window.End})
	_, page, _ := splitPage(sh.value)
	data := sh.object()
	for _, k := range []string{"hasMore", "nextPageCursor", "nextCursor"} {
		delete(data, k)
	}
	notes := sh.notes()
	if in.Cursor != "" && (in.Range != "" || windowed) {
		notes = append(notes, pinnedNote)
	}
	return &envelope{Data: data, Page: page, Scope: q.scope, Notes: notes,
		Summary: "Stored reports for this route. They show what was heard in the window, not current reachability."}, nil
}

type areaLinksInput struct {
	AreaA     string `json:"areaA" jsonschema:"IATA codes of the first group, with commas: up to 20, or 10 for one_way."`
	AreaB     string `json:"areaB" jsonschema:"IATA codes of the second group, likewise."`
	Direction string `json:"direction,omitempty" enum:"both_ways,one_way" jsonschema:"both_ways (default), or one_way from areaA to areaB."`
	Hours     int    `json:"hours,omitempty" min:"1" max:"72" jsonschema:"Hours back, 1-72. Default 24."`
	Limit     int    `json:"limit,omitempty" min:"1" max:"30" jsonschema:"one_way: relays to return, 1-30. Default 15."`
	Map       bool   `json:"map,omitempty" jsonschema:"both_ways: also return map data, straight links between adjacent matched hops with numbered nodes."`
}

func (in areaLinksInput) smaller() string {
	switch {
	case in.Direction == "one_way":
		return "a lower limit"
	case in.Map:
		return "fewer hours, or leave map out"
	}
	return "fewer hours"
}

func (s *service) analyzeAreaLinks(ctx context.Context, in areaLinksInput) (*envelope, error) {
	most, err := 20, refuse("both_ways", option{"limit", in.Limit != 0})
	if in.Direction == "one_way" {
		most, err = 10, refuse("one_way", option{"map", in.Map})
	}
	if err != nil {
		return nil, err
	}
	a, err := s.codes(ctx, "areaA", in.AreaA, most)
	if err != nil {
		return nil, err
	}
	b, err := s.codes(ctx, "areaB", in.AreaB, most)
	if err != nil {
		return nil, err
	}
	hours := cmp.Or(in.Hours, 24)
	scope := map[string]any{"areaA": a, "areaB": b, "hours": hours, "direction": cmp.Or(in.Direction, "both_ways")}
	if in.Direction == "one_way" {
		return s.carriers(ctx, in, scope, a, b, hours)
	}
	return s.crossings(ctx, in, scope, a, b, hours)
}

// carriers finds the relays that brought adverts from one group of areas to another.
func (s *service) carriers(ctx context.Context, in areaLinksInput, scope map[string]any, from, to []string, hours int) (*envelope, error) {
	var found api.AreaCarriers
	if err := s.read(ctx, "/routes/carriers", url.Values{"fromIata": {strings.Join(from, ",")}, "toIata": {strings.Join(to, ",")},
		"hours": {strconv.Itoa(hours)}, "limit": {strconv.Itoa(cmp.Or(in.Limit, 15))}}, &found); err != nil {
		return nil, err
	}
	env, err := analysis(found, scope, []string{
		"A relay is named by a short path hash that several relays can share: exact and likely matches name one relay, ambiguous ones list candidates and none of them may be right."})
	if err != nil {
		return nil, err
	}
	switch {
	case found.Packets == 0:
		env.Summary = "No advert sent in areaA was heard in areaB in the window."
	case len(found.Carriers) == 0:
		env.Summary = fmt.Sprintf("%d advert(s) crossed, but no relay on their paths could be read.", found.Packets)
	default:
		env.Summary = fmt.Sprintf("%d advert(s) crossed in %d hours; the busiest relay was on %d%% of them.", found.Packets, hours, percent(found.Carriers[0].Share))
	}
	return env, nil
}

// crossings finds the repeaters that flood traffic went through between two groups of areas.
func (s *service) crossings(ctx context.Context, in areaLinksInput, scope map[string]any, sideA, sideB []string, hours int) (*envelope, error) {
	var found api.Crossings
	if err := s.read(ctx, "/routes/crossings", url.Values{"sideA": {strings.Join(sideA, ",")}, "sideB": {strings.Join(sideB, ",")},
		"hours": {strconv.Itoa(hours)}}, &found); err != nil {
		return nil, err
	}
	notes, mapLeftOut := found.Notes, found.Map != nil && !in.Map
	found.Notes = nil
	if mapLeftOut {
		found.Map = nil
	}
	env, err := analysis(found, scope, notes)
	if err != nil {
		return nil, err
	}
	if mapLeftOut {
		env.Data.(map[string]any)["mapAvailable"] = "Call again with map true for the links and numbered nodes."
	}
	if found.CrossingPackets == 0 {
		env.Summary = "No flood packet was heard on both sides in the window."
		return env, nil
	}
	env.Summary = fmt.Sprintf("%d packet(s) were heard on both sides (%d from areaA, %d from areaB, %d unclear); %d%% of hops could be matched to one repeater.",
		found.CrossingPackets, found.AToB, found.BToA, found.UnclearDirection, percent(found.HopsMatchedShare))
	if len(found.Repeaters) > 0 {
		top := found.Repeaters[0]
		env.Summary += fmt.Sprintf(" Most often on crossing paths: %s (%d%%).", quote(top.Name), percent(top.Share))
	}
	return env, nil
}

type repeaterReachInput struct {
	nodeInput
	Hours   int  `json:"hours,omitempty" min:"1" max:"72" jsonschema:"Hours back, 1-72. Default 24."`
	MaxHops int  `json:"maxHops,omitempty" min:"1" max:"63" jsonschema:"Only count hearings at up to this many hops, e.g. 3."`
	Map     bool `json:"map,omitempty" jsonschema:"Also return every placed observer that heard one, with position and minimum hops. Default false."`
}

func (in repeaterReachInput) smaller() string {
	if in.Map {
		return "fewer hours, or leave map out"
	}
	return "fewer hours"
}

func (s *service) repeaterReach(ctx context.Context, in repeaterReachInput) (*envelope, error) {
	e, err := s.node(ctx, in.nodeInput)
	if err != nil {
		return nil, err
	}
	q, hours := e.query(), cmp.Or(in.Hours, 24)
	q.number("hours", hours)
	q.scope["hours"] = hours
	if in.MaxHops != 0 {
		q.number("maxHops", in.MaxHops)
		q.scope["maxHops"] = in.MaxHops
	}
	var found api.NodeReach
	if err := s.read(ctx, e.path("/reach"), q.params, &found); err != nil {
		return nil, err
	}
	notes := found.Notes
	found.Notes = nil
	if !in.Map {
		found.Observers = nil
	}
	env, err := analysis(found, q.scope, notes)
	if err != nil {
		return nil, err
	}
	switch {
	case found.Packets == 0:
		env.Summary = "No flood packet with this repeater as its first hop was found in the window."
	case found.FarthestKm == nil:
		env.Summary = fmt.Sprintf("%d packet(s) went through it first and were heard in %d area(s); no observer that heard them has a known position.", found.Packets, len(found.Areas))
	default:
		env.Summary = fmt.Sprintf("%d packet(s) went through it first and were heard in %d area(s); the farthest placed observer was %.0f km away.", found.Packets, len(found.Areas), *found.FarthestKm)
	}
	return env, nil
}

// analysis answers with an analysis whose own notes stand ahead of the warning about names.
func analysis(found any, scope map[string]any, notes []string) (*envelope, error) {
	sh, err := shapeValue(found, false)
	if err != nil {
		return nil, err
	}
	return &envelope{Data: sh.object(), Scope: scope, Notes: append(notes, untrustedNote)}, nil
}

func percent(share float64) int { return int(100*share + 0.5) }
