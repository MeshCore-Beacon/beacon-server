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

// resolveNode turns a UUID, name or public key into a node ID. A nil entity with an envelope means
// the caller has to choose or nothing matched.
func (s *service) resolveNode(ctx context.Context, ref string, areaQuery url.Values) (*entity, *envelope, error) {
	if uuidSpec.MatchString(ref) {
		return &entity{ID: strings.ToLower(ref)}, nil, nil
	}
	hasMore := false
	search := func(param, value string) ([]map[string]any, error) {
		q := url.Values{param: {value}, "limit": {"6"}}
		for k, v := range areaQuery {
			q[k] = v
		}
		raw, err := s.get(ctx, "/nodes", q)
		if err != nil {
			return nil, err
		}
		rows, more, err := decodeEntityPage(raw)
		hasMore = more
		return rows, err
	}
	var found []map[string]any
	var err error
	isHex := hexSpec.MatchString(ref)
	switch {
	case isHex && len(ref) == 64:
		found, err = search("pubkey", ref)
	default:
		if found, err = search("name", ref); err == nil && len(found) == 0 && isHex && len(ref) >= 6 {
			found, err = search("pubkeyPrefix", ref)
		}
	}
	if err != nil {
		return nil, nil, err
	}
	return pickPageWithDiagnostics(ctx, "node", ref, found, hasMore, "name", func(m map[string]any) map[string]any {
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
	raw, err := s.get(ctx, "/observers", q)
	if err != nil {
		return nil, nil, err
	}
	rows, more, err := decodeEntityPage(raw)
	if err != nil {
		return nil, nil, err
	}
	return pickPageWithDiagnostics(ctx, "observer", ref, rows, more, "displayName", func(m map[string]any) map[string]any {
		return keep(m, "id", "displayName", "iata", "status", "observerType", "lastSeen")
	})
}

// decodeEntityPage checks structure before interpreting an empty search as
// not_found. Preserve JSON integers and the original name for exact matching.
func decodeEntityPage(raw json.RawMessage) ([]map[string]any, bool, error) {
	bad := &callError{Code: codeInternal, Message: "Entity search returned a malformed page."}
	var decoded map[string]any
	if err := decodeArguments(raw, &decoded); err != nil {
		return nil, false, bad
	}
	rows, page, err := checkedList(decoded, true)
	if err != nil {
		return nil, false, bad
	}
	found := make([]map[string]any, 0, len(rows))
	for _, value := range rows {
		row, ok := value.(map[string]any)
		id, _ := row["id"].(string)
		if !ok || !uuidSpec.MatchString(id) {
			return nil, false, bad
		}
		found = append(found, row)
	}
	return found, page.HasMore, nil
}

func pickPageWithDiagnostics(ctx context.Context, kind, ref string, rows []map[string]any, more bool, nameKey string, brief func(map[string]any) map[string]any) (*entity, *envelope, error) {
	sh := shaped{userText: len(rows) > 0}
	for _, row := range rows {
		for _, value := range brief(row) {
			if str, ok := value.(string); ok && cleanString(str, 80) != str {
				sh.textModified = true
			}
		}
	}
	trackShape(ctx, sh)
	return pickPage(kind, ref, rows, more, nameKey, brief)
}

// pick settles on one match: the only one, or the only exact name. Anything else goes back to the caller.
func pick(kind, ref string, found []map[string]any, nameKey string, brief func(map[string]any) map[string]any) (*entity, *envelope, error) {
	return pickPage(kind, ref, found, false, nameKey, brief)
}

func pickPage(kind, ref string, found []map[string]any, hasMore bool, nameKey string, brief func(map[string]any) map[string]any) (*entity, *envelope, error) {
	if hasMore && len(found) == 0 {
		return nil, nil, &callError{Code: codeInternal, Message: "Entity search reported more matches but returned no candidates; narrow the query or retry."}
	}
	chosen := -1
	if hasMore {
		// An unseen page may contain another exact match. Do not silently
		// resolve a broad name or hash to the one visible exact candidate.
	} else if len(found) == 1 {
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
	if chosen >= 0 {
		id, _ := found[chosen]["id"].(string)
		name, _ := found[chosen][nameKey].(string)
		if uuidSpec.MatchString(id) {
			return &entity{ID: strings.ToLower(id), Name: cleanString(name, 80)}, nil, nil
		}
	}
	candidates := []map[string]any{}
	for i, m := range found {
		if i == maxCandidates {
			break
		}
		c := brief(m)
		id, _ := c["id"].(string)
		if !uuidSpec.MatchString(id) {
			return nil, nil, &callError{Code: codeInternal, Message: "Entity search returned an invalid entity ID."}
		}
		for k, v := range c {
			if str, ok := v.(string); ok {
				c[k] = cleanString(str, 80)
			}
		}
		candidates = append(candidates, c)
	}
	env := ambiguous(kind, ref, candidates)
	if hasMore || len(found) > maxCandidates {
		env.Summary = "The search for " + quote(ref) + " is incomplete. Narrow the query or choose a known ID."
		n := len(candidates)
		env.Page = &pageInfo{Truncated: true, ReturnedCount: &n}
		env.Notes = append(env.Notes, "Candidate list is incomplete. Narrow the name/key or choose a known ID; do not assume there are only these matches.")
	}
	return nil, env, nil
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
