// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"cmp"
	"context"
	"fmt"
	"net/url"
	"slices"
	"time"

	"github.com/MeshCore-Beacon/beacon-server/internal/api"
)

func (s *service) addCompareTool() {
	addTool(s, "beacon_compare", "Compare two things",
		"Two nodes, observers or areas side by side. For nodes and areas quality.comparable says whether both cover the same time, and any at all. nodes: details and how much each was heard in the last 24h or 7d. observers: how many flood packets each reported, how many both heard and what each missed, to judge coverage. areas: packets, observations, active observers and node types over the same 24-hour window as beacon_get_network_overview; compare packets, since more observers only means more coverage.",
		s.compare)
}

type compareInput struct {
	Kind      string `json:"kind" enum:"nodes,observers,areas" jsonschema:"What a and b are."`
	A         string `json:"a" jsonschema:"First: a node's or observer's UUID, name or public key, or an area's IATA code or region slug."`
	B         string `json:"b" jsonschema:"Second, likewise."`
	Range     string `json:"range,omitempty" enum:"24h,168h" jsonschema:"nodes: activity window. Default 24h."`
	Since     string `json:"since,omitempty" jsonschema:"observers: window start, an age (24h, 7d), a date or ISO 8601 time. Default 24h ago."`
	Until     string `json:"until,omitempty" jsonschema:"observers: window end, likewise. Default now."`
	areaInput        // observers: limits the packets compared
	detailInput
}

func (s *service) compare(ctx context.Context, in compareInput) (*envelope, error) {
	use := "kind " + in.Kind
	trailing := option{"range", in.Range != ""}
	window := []option{{"since", in.Since != ""}, {"until", in.Until != ""}, {"iata or region", in.given()}}
	var run func(context.Context, compareInput) (*envelope, error)
	var err error
	switch in.Kind {
	case "nodes":
		run, err = s.compareNodes, refuse(use, window...)
	case "observers":
		run, err = s.compareObservers, refuse(use, trailing)
	case "areas":
		run, err = s.compareAreas, refuse(use, append(window, trailing)...)
	}
	if err != nil {
		return nil, err
	}
	env, err := run(ctx, in)
	if err != nil {
		return nil, err
	}
	env.Scope["kind"] = in.Kind
	return env, nil
}

func (s *service) compareNodes(ctx context.Context, in compareInput) (*envelope, error) {
	trailing := cmp.Or(in.Range, "24h")
	data, scope, sides, notes := map[string]any{}, map[string]any{"range": trailing}, []measured{}, []string{untrustedNote}
	for _, side := range []struct{ argument, ref string }{{"a", in.A}, {"b", in.B}} {
		e, err := s.resolve(ctx, api.EntityNode, side.argument, side.ref, areaInput{})
		if err != nil {
			return nil, err
		}
		details, err := s.fetch(ctx, e.path(""), nil, in.detailed())
		if err != nil {
			return nil, err
		}
		act, err := s.nodeActivity(ctx, e, trailing)
		if err != nil {
			return nil, err
		}
		node := details.object()
		delete(node, "neighbors")
		data[side.argument] = map[string]any{"node": node, "activity": activityTotals(&act)}
		scope[side.argument] = e.ID
		if act.RequestedStart != nil {
			notes = append(notes, "Side "+side.argument+": "+lostBeginning)
		}
		m := measured{span: activityWindow(&act), none: activityCoverage(&act) == coverageNone}
		if gap := unknownActivity(&act); gap != nil {
			m.unknown = []int64{gap.since, gap.until}
		}
		sides = append(sides, m)
	}
	quality, same := comparability(sides[0], sides[1])
	summary := "Two nodes over the same window."
	if !same {
		summary = "Two nodes whose numbers cannot be set against each other; quality.reason says why."
	}
	return &envelope{Data: data, Scope: scope, Quality: quality, Notes: notes,
		Summary: summary + " Heard counts depend on which observers are near each node."}, nil
}

// measured is the time one side of a comparison covers: its window, what in it is unknown, and whether that is all.
type measured struct {
	span
	unknown []int64
	none    bool
}

// comparability says whether two sides cover the same time, and if not, why. Two sides that know nothing are alike
// and still have nothing to compare.
func comparability(a, b measured) (quality map[string]any, same bool) {
	switch {
	case a.span != b.span:
		apart := max(a.since-b.since, b.since-a.since, a.until-b.until, b.until-a.until)
		return map[string]any{"comparable": false, "reason": "different_bounds", "boundsDifferBySeconds": float64(apart) / 1000}, false
	case a.none || b.none:
		return map[string]any{"comparable": false, "reason": "no_coverage"}, false
	case !slices.Equal(a.unknown, b.unknown):
		return map[string]any{"comparable": false, "reason": "different_missing_hours"}, false
	}
	return map[string]any{"comparable": true}, true
}

func (s *service) compareObservers(ctx context.Context, in compareInput) (*envelope, error) {
	q, err := s.inArea(ctx, in.areaInput)
	if err != nil {
		return nil, err
	}
	if err := q.window(in.Since, in.Until, 24*time.Hour, true); err != nil {
		return nil, err
	}
	if in.given() {
		q.scope["areaLimits"] = "which packets are compared: those heard there. The observers may be anywhere"
	}
	for _, side := range []struct{ argument, param, ref string }{{"a", "observerA", in.A}, {"b", "observerB", in.B}} {
		e, err := s.resolve(ctx, api.EntityObserver, side.argument, side.ref, areaInput{})
		if err != nil {
			return nil, err
		}
		q.text(side.param, e.ID)
		q.scope[side.argument] = e.ID
	}
	return s.one(ctx, "/stats/observer-comparison", q, in.detailed(), "Observer comparison. A packet one side missed says nothing about why.")
}

func (s *service) compareAreas(ctx context.Context, in compareInput) (*envelope, error) {
	type side struct {
		argument, name string
		params         url.Values
		overview       api.StatsOverview
	}
	a, b := &side{argument: "a", name: in.A}, &side{argument: "b", name: in.B}
	sides := []*side{a, b}
	var err error
	for _, x := range sides {
		if x.params, x.name, err = s.areaNamed(ctx, x.argument, x.name); err != nil {
			return nil, err
		}
	}
	look := func(x *side) error { return s.read(ctx, "/stats/overview", x.params, &x.overview) }
	for _, x := range sides {
		if err := look(x); err != nil {
			return nil, err
		}
	}
	if a.overview.Until != b.overview.Until {
		// The window moved on between the two reads; bring the older one up to it, once.
		older := a
		if b.overview.Until < a.overview.Until {
			older = b
		}
		if err := look(older); err != nil {
			return nil, err
		}
	}
	h := overviewHours(a.overview)
	quality, same := comparability(h.measured(), overviewHours(b.overview).measured())
	scope, data := map[string]any{}, map[string]any{}
	for _, x := range sides {
		types, err := s.fetch(ctx, "/stats/node-types", x.params, in.detailed())
		if err != nil {
			return nil, err
		}
		scope[x.argument] = x.name
		data[x.argument] = map[string]any{"area": x.name, "since": isoTime(x.overview.Since), "until": isoTime(x.overview.Until),
			"overview": overviewData(x.overview), "nodeTypes": types.value}
		quality[x.argument] = overviewHours(x.overview).quality()
	}
	summary := "Both areas over the same hours."
	if !same {
		summary = "The two areas' numbers cannot be set against each other; quality.reason says why."
	}
	if quality["reason"] != "different_bounds" {
		covered(scope, h.span)
	}
	return &envelope{Data: data, Scope: scope, Quality: quality,
		Summary: fmt.Sprintf("%s Area a: %s Area b: %s %s nodeTypes are inventories without a window.",
			summary, h, overviewHours(b.overview), packetCountingNote)}, nil
}
