// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"context"
	"fmt"
	"net/url"
	"sort"
	"strings"
)

func (s *service) suggestScope(ctx context.Context, env *envelope, requested string) {
	rows, ok := env.Data.([]any)
	if !ok || len(rows) != 0 || (env.Page != nil && env.Page.HasMore) {
		return
	}
	raw, err := s.get(ctx, "/scopes", nil)
	if err != nil {
		return // suggestions must not turn a valid empty result into an error
	}
	sh, err := shapeFor(ctx, raw, true)
	if err != nil {
		return
	}
	names, _ := sh.value.([]any)
	var alternatives []string
	for _, v := range names {
		name, ok := v.(string)
		if !ok {
			continue
		}
		if name == requested {
			return // the exact scope exists; no basis to suggest a replacement
		}
		if strings.EqualFold(name, requested) && len(alternatives) < 5 {
			alternatives = append(alternatives, name)
		}
	}
	if len(alternatives) == 0 {
		return
	}
	sort.Strings(alternatives)
	if env.Scope == nil {
		env.Scope = map[string]any{}
	}
	env.Scope["didYouMean"] = map[string]any{"scope": alternatives, "source": "known_global_scope_names"}
	env.Notes = append(env.Notes, "Scope names are case-sensitive. Suggested spellings are known names, not proof of traffic in the selected window. No filter was changed.")
}

func (s *service) addObserverTypeFacets(ctx context.Context, env *envelope, q url.Values) {
	sample := cloneQuery(q)
	sample.Del("type")
	sample.Del("cursor")
	sample.Del("pageCursor")
	sample.Set("limit", fmt.Sprint(maxLimit))
	raw, err := s.get(ctx, "/observers", sample)
	if err != nil {
		env.Notes = append(env.Notes, "Observer type facets unavailable; the main search result is unchanged.")
		return
	}
	sh, err := shapeFor(ctx, raw, true)
	if err != nil {
		env.Notes = append(env.Notes, "Observer type facets unavailable; the main search result is unchanged.")
		return
	}
	rows, page, err := checkedList(sh.value, true)
	if err != nil {
		env.Notes = append(env.Notes, "Observer type facets unavailable; the main search result is unchanged.")
		return
	}
	counts := map[string]int{}
	unknown := 0
	for _, v := range rows {
		row, _ := v.(map[string]any)
		name, _ := row["observerType"].(string)
		if name == "" {
			unknown++
			continue
		}
		counts[name]++
	}
	env.Scope["typeFacets"] = map[string]any{"counts": counts, "sampledRows": len(rows), "unknownTypeRows": unknown, "complete": !page.HasMore, "sampleQuery": sample}
}
