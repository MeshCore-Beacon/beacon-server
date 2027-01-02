// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"cmp"
	"context"
	"maps"
	"net/url"
	"regexp"
	"strconv"
	"strings"

	"github.com/MeshCore-Beacon/beacon-server/internal/api"
)

const (
	maxCandidates = 5
	// A candidate lists at most this many of the areas a node was heard in.
	maxCandidateAreas = 10
)

var uuidSpec = regexp.MustCompile("^" + id36 + "$")

// entity is a node or observer a caller named.
type entity struct {
	kind      string // api.EntityNode or api.EntityObserver
	ID        string
	Name      string
	matchType string         // how the name or key matched; empty when the caller gave the ID
	area      map[string]any // the area the caller asked for; nil when none
}

// path is the entity's REST address, followed by rest.
func (e *entity) path(rest string) string { return "/" + e.kind + "s/" + e.ID + rest }

// label names the entity in a summary.
func (e *entity) label() string { return quote(cmp.Or(e.Name, e.ID)) }

// query starts a read about the entity. Its scope says which one it is and how it was found. An area only
// picks the entity: what follows is everything known about it.
func (e *entity) query() *query {
	q := newQuery()
	q.scope[e.kind+"Id"] = e.ID
	if e.Name != "" {
		q.scope[e.kind+"Name"] = e.Name
	}
	if e.matchType != "" {
		q.scope["matchType"] = e.matchType
	}
	if e.area != nil {
		maps.Copy(q.scope, e.area)
		q.scope["areaLimits"] = "which " + e.kind + " is meant, not the data"
	}
	return q
}

func (s *service) node(ctx context.Context, in nodeInput) (*entity, error) {
	return s.resolve(ctx, api.EntityNode, "node", in.Node, in.areaInput)
}

func (s *service) observer(ctx context.Context, in observerInput) (*entity, error) {
	return s.resolve(ctx, api.EntityObserver, "observer", in.Observer, in.areaInput)
}

// resolve turns a UUID, name or public key into one entity. It ends with a verdict when nothing matches or the
// caller has to choose. One exact match wins over any partial ones; two exact ones do not.
func (s *service) resolve(ctx context.Context, kind, argument, ref string, area areaInput) (*entity, error) {
	q, err := s.inArea(ctx, area)
	if err != nil {
		return nil, err
	}
	e := &entity{kind: kind}
	if len(q.params) > 0 {
		e.area = q.scope
	} else if uuidSpec.MatchString(ref) {
		// The read that follows reports an ID that does not exist.
		e.ID = strings.ToLower(ref)
		return e, nil
	}
	found, err := s.findEntities(ctx, kind, ref, q.params, maxCandidates)
	if err != nil {
		return nil, err
	}
	if len(found.Items) == 0 {
		return nil, s.noEntity(ctx, kind, ref, q)
	}
	exact := 0
	for _, m := range found.Items {
		if m.MatchType == "id" || m.MatchType == "exact_name" {
			exact++
		}
	}
	best := found.Items[0] // exact matches sort first
	if best.MatchType == "id" || exact == 1 || exact == 0 && len(found.Items) == 1 && !found.HasMore {
		e.ID, e.Name, e.matchType = best.ID.String(), cleanString(best.Name, 80), best.MatchType
		return e, nil
	}
	return nil, &verdict{envelope{
		Status: "ambiguous", Argument: argument, Query: cleanString(ref, 80), Scope: q.scope,
		Candidates: candidates(found.Items), HasMore: &found.HasMore, Notes: []string{untrustedNote},
		Summary: "Several " + kind + "s match " + quote(ref) + ". Call again with " + argument + " set to a candidate's id.",
	}}
}

// findEntities asks the server what an identifier could mean, best match first. kind may be empty.
func (s *service) findEntities(ctx context.Context, kind, ref string, area url.Values, limit int) (found api.EntityMatches, err error) {
	params := url.Values{"query": {ref}, "limit": {strconv.Itoa(limit)}}
	if kind != "" {
		params.Set("kind", kind)
	}
	maps.Copy(params, area)
	err = s.read(ctx, "/entities", params, &found)
	return found, err
}

// noEntity says why an identifier matched nothing: outside the area asked for, or not at all.
func (s *service) noEntity(ctx context.Context, kind, ref string, q *query) error {
	what := cmp.Or(kind, "node or observer")
	v := &verdict{envelope{Status: "not_found", Kind: kind, Query: cleanString(ref, 80), Scope: q.scope, Summary: "No " + what + " matches " + quote(ref) + "."}}
	if len(q.params) == 0 {
		return v
	}
	elsewhere, err := s.findEntities(ctx, kind, ref, nil, 1)
	if err != nil {
		return err
	}
	if len(elsewhere.Items) > 0 {
		v.Reason = "outside_requested_area"
		v.Summary = "A " + what + " matches " + quote(ref) + ", but not in the area asked for. Leave the area out to use it."
	}
	return v
}

// candidates gives nodes and observers the one small shape they have in lookups and choices.
func candidates(list []api.EntityMatch) []map[string]any {
	out := make([]map[string]any, len(list))
	for i, m := range list {
		row := map[string]any{"id": m.ID.String(), "kind": m.Kind, "matchType": m.MatchType}
		if m.Name != "" {
			row["name"] = cleanString(m.Name, 80)
		}
		if m.Type != "" {
			row["type"] = cleanString(m.Type, 80)
		}
		if m.LastSeen > 0 {
			row["lastSeen"] = isoTime(m.LastSeen)
		}
		if n := len(m.IATAs); n > 0 {
			row["areas"] = m.IATAs[:min(n, maxCandidateAreas)]
			if n > maxCandidateAreas {
				row["areaCount"] = n
			}
		}
		out[i] = row
	}
	return out
}
