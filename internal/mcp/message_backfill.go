// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"encoding/json"
	"fmt"
)

// Unlike packet observation backfill, message backfill exposes the row ID.
// Look ahead one row and advance only to the last row actually returned.
func messageBackfillResult(raw json.RawMessage, a *searchMessagesInput, scope map[string]any) (*envelope, error) {
	sh, err := shape(raw, detailed(a.Detail, ""))
	if err != nil {
		return nil, err
	}
	rows, ok := sh.value.([]any)
	if !ok {
		return nil, &callError{Code: codeInternal, Message: "Message backfill returned an unexpected result."}
	}
	previous := int64(valueOr(a.AfterId, 0))
	checkpoint := previous
	for i, value := range rows {
		row, _ := value.(map[string]any)
		number, _ := row["id"].(json.Number)
		id, err := number.Int64()
		if err != nil || id <= previous || id > 1<<53-1 {
			return nil, &callError{Code: codeInternal, Message: "Message backfill returned an invalid or non-increasing ID; no checkpoint was advanced."}
		}
		previous = id
		if i < valueOr(a.Limit, defaultLimit) {
			checkpoint = id
		}
	}
	more := len(rows) > valueOr(a.Limit, defaultLimit)
	if more {
		rows = rows[:valueOr(a.Limit, defaultLimit)]
	}
	n := len(rows)
	scope["nextAfterId"] = checkpoint
	scope["additionalRowsExist"] = more
	scope["continuationAvailable"] = true
	env := &envelope{
		Data: rows, Scope: scope,
		Page:    &pageInfo{Truncated: more, ReturnedCount: &n},
		Summary: fmt.Sprintf("%d message(s), oldest first.", n),
		Notes:   []string{"Resume with scope.nextAfterId as afterId and the original area and scope. additionalRowsExist indicates lookahead rows. This is an ID-based checkpoint, not a commit-safe replay guarantee."},
	}
	env.Notes = sh.appendNotes(env.Notes)
	return env, nil
}
