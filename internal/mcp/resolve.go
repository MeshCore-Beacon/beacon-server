// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"context"
	"encoding/json"
	"net/url"
	"strings"
)

const maxCandidates = 5

// entity is a node or observer a caller named.
type entity struct {
	ID   string
	Name string
}

// ambiguous is returned when a reference matches several entities or none by name.
func ambiguous(kind, ref string, candidates []map[string]any) *envelope {
	if len(candidates) == 0 {
		return &envelope{Status: "not_found", Summary: "No " + kind + " matches " + quote(ref) + "."}
	}
	return &envelope{Status: "ambiguous", Candidates: candidates, Notes: []string{untrustedNote},
		Summary: "Several " + kind + "s match " + quote(ref) + ". Ask which one is meant, then call again with its id."}
}

func quote(s string) string { return `"` + cleanString(s, 80) + `"` }

type entityPage struct {
	Items   []map[string]any `json:"items"`
	HasMore bool             `json:"hasMore"`
}

// resolveNode turns a UUID, name or public key into a node ID. A nil entity with an envelope means
// the caller has to choose or nothing matched.
func (s *service) resolveNode(ctx context.Context, ref string, areaQuery url.Values) (*entity, *envelope, error) {
	if uuidSpec.MatchString(ref) {
		return &entity{ID: strings.ToLower(ref)}, nil, nil
	}
	search := func(param, value string) (entityPage, error) {
		q := url.Values{param: {value}, "limit": {"6"}}
		for k, v := range areaQuery {
			q[k] = v
		}
		return s.searchEntities(ctx, "/nodes", q)
	}
	var found entityPage
	var err error
	isHex := hexSpec.MatchString(ref)
	switch {
	case isHex && len(ref) == 64:
		found, err = search("pubkey", ref)
	default:
		if found, err = search("name", ref); err == nil && len(found.Items) == 0 && isHex && len(ref) >= 6 {
			found, err = search("pubkeyPrefix", ref)
		}
	}
	if err != nil {
		return nil, nil, err
	}
	return pick("node", ref, found, "name", func(m map[string]any) map[string]any {
		return keep(m, "id", "name", "nodeTypeName", "publicKey", "lastSeen", "iatas")
	})
}

// resolveObserver turns a UUID or display name into an observer ID.
func (s *service) resolveObserver(ctx context.Context, ref string, areaQuery url.Values) (*entity, *envelope, error) {
	if uuidSpec.MatchString(ref) {
		return &entity{ID: strings.ToLower(ref)}, nil, nil
	}
	q := url.Values{"name": {ref}, "limit": {"6"}}
	for k, v := range areaQuery {
		q[k] = v
	}
	page, err := s.searchEntities(ctx, "/observers", q)
	if err != nil {
		return nil, nil, err
	}
	return pick("observer", ref, page, "displayName", func(m map[string]any) map[string]any {
		return keep(m, "id", "displayName", "iata", "status", "observerType", "lastSeen")
	})
}

func (s *service) searchEntities(ctx context.Context, path string, q url.Values) (entityPage, error) {
	var page entityPage
	raw, err := s.get(ctx, path, q)
	if err != nil {
		return page, err
	}
	if err := json.Unmarshal(raw, &page); err != nil {
		return page, &callError{Code: codeInternal, Message: "The server returned data that could not be read."}
	}
	return page, nil
}

// An exact name is unique only if we saw the entire result set.
func pick(kind, ref string, page entityPage, nameKey string, brief func(map[string]any) map[string]any) (*entity, *envelope, error) {
	found := page.Items
	chosen := -1
	if len(found) == 1 {
		chosen = 0
	} else {
		for i, m := range found {
			if name, _ := m[nameKey].(string); strings.EqualFold(strings.TrimSpace(name), ref) {
				if chosen >= 0 {
					chosen = -1
					break
				}
				chosen = i
			}
		}
	}
	if chosen >= 0 && !page.HasMore {
		id, _ := found[chosen]["id"].(string)
		name, _ := found[chosen][nameKey].(string)
		if id != "" {
			return &entity{ID: id, Name: cleanString(name, 80)}, nil, nil
		}
	}
	candidates := []map[string]any{}
	for i, m := range found {
		if i == maxCandidates {
			break
		}
		// Keep a possible exact match in the bounded list even when it was the sixth row.
		if i == maxCandidates-1 && chosen >= maxCandidates {
			m = found[chosen]
		}
		c := brief(m)
		for k, v := range c {
			if str, ok := v.(string); ok {
				c[k] = cleanString(str, 80)
			}
		}
		candidates = append(candidates, c)
	}
	return nil, ambiguous(kind, ref, candidates), nil
}

func keep(m map[string]any, keys ...string) map[string]any {
	out := map[string]any{}
	for _, k := range keys {
		if v, ok := m[k]; ok && v != nil {
			out[k] = v
		}
	}
	return out
}
