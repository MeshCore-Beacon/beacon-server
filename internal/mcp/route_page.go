// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/url"
	"strconv"
	"strings"
)

// Bind the cursor to area/hop filters. This is not authorization or a
// snapshot: live routes can change between calls.
type routePageCursor struct {
	Area     string `json:"area"`
	Hops     string `json:"hops"`
	LastSeen int64  `json:"lastSeen"`
	ID       int64  `json:"id"`
}

func (s *service) listRoutePage(ctx context.Context, a *searchRoutesInput, q url.Values, scope map[string]any) (*envelope, error) {
	area := strings.Join(canonicalAreaSet(strings.Split(q.Get("iatas"), ",")), ",")
	hops := q.Get("hopCount")
	if token := a.Cursor; token != "" {
		raw, err := base64.RawURLEncoding.DecodeString(token)
		var cursor routePageCursor
		if err != nil || json.Unmarshal(raw, &cursor) != nil || cursor.Area != area || cursor.Hops != hops || cursor.ID <= 0 || cursor.LastSeen <= 0 {
			return nil, errInvalid("Invalid route cursor or changed filters. Reuse page.nextCursor with the same iata and hopCount.")
		}
		q.Set("cursor", strconv.FormatInt(cursor.LastSeen, 10))
		q.Set("cursorId", strconv.FormatInt(cursor.ID, 10))
	}
	scope["effectiveQuery"] = q
	scope["limit"] = valueOr(a.Limit, defaultLimit)
	raw, err := s.get(ctx, "/routes", q)
	if err != nil {
		return nil, err
	}
	sh, err := shapeFor(ctx, raw, true)
	if err != nil {
		return nil, err
	}
	rows, ok := sh.value.([]any)
	if !ok {
		return nil, &callError{Code: codeInternal, Message: "Route listing returned an unexpected result."}
	}
	more := len(rows) > valueOr(a.Limit, defaultLimit)
	if more {
		rows = rows[:valueOr(a.Limit, defaultLimit)]
	}
	n := len(rows)
	page := &pageInfo{HasMore: more, ReturnedCount: &n}
	if more {
		last, _ := rows[n-1].(map[string]any)
		idValue, _ := last["id"].(json.Number)
		timeValue, _ := last["lastSeen"].(json.Number)
		id, e1 := idValue.Int64()
		at, e2 := timeValue.Int64()
		if e1 != nil || e2 != nil || id <= 0 || at <= 0 {
			return nil, &callError{Code: codeInternal, Message: "Route result has no valid continuation key."}
		}
		b, err := json.Marshal(routePageCursor{Area: area, Hops: hops, LastSeen: at, ID: id})
		if err != nil {
			return nil, err
		}
		page.NextCursor = base64.RawURLEncoding.EncodeToString(b)
	}
	final := shaped{}
	env := &envelope{Data: final.walk("", rows, detailed(a.Detail, "")), Page: page, Scope: scope, Summary: fmt.Sprintf("%d saved route(s). Observation counts are historical, not evidence of present reachability.", n), Notes: []string{untrustedNote}}
	env.Notes = final.appendNotes(env.Notes)
	if more {
		env.Notes = append(env.Notes, "Continue with page.nextCursor and the same filters; routes may change between pages.")
	}
	return env, nil
}
