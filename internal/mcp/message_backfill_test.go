// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import "testing"

func TestMessageBackfillCheckpoint(t *testing.T) {
	f := newFakeReads()
	f.json("/messages/backfill", `[{"id":11,"content":"one"},{"id":12,"content":"two"},{"id":13,"content":"three"}]`)
	cs := connect(t, newTestServer(t, testConfig(t, nil), f).URL, "")
	env, res := call(t, cs, "beacon_search_messages", map[string]any{"afterId": 10, "limit": 2})
	if res.IsError || env.Page == nil || !env.Page.Truncated || env.Scope["additionalRowsExist"] != true || len(env.Data.([]any)) != 2 {
		t.Fatalf("backfill: %+v", env)
	}
	if got := env.Scope["nextAfterId"]; got != float64(12) {
		t.Fatalf("checkpoint advanced beyond returned rows: %v", got)
	}
	if q := f.last(t).URL.Query(); q.Get("limit") != "3" {
		t.Fatalf("no lookahead: %v", q)
	}
	f.json("/messages/backfill", `[{"id":13,"content":"three"}]`)
	env, res = call(t, cs, "beacon_search_messages", map[string]any{"afterId": 12, "limit": 2})
	if res.IsError || env.Page == nil || env.Page.Truncated || env.Scope["additionalRowsExist"] != false || env.Scope["nextAfterId"] != float64(13) {
		t.Fatalf("last page: %+v", env)
	}
	f.json("/messages/backfill", `[]`)
	env, res = call(t, cs, "beacon_search_messages", map[string]any{"afterId": 13, "limit": 2})
	if res.IsError || env.Scope["nextAfterId"] != float64(13) {
		t.Fatalf("empty page changed checkpoint: %+v", env)
	}
	for _, body := range []string{`[{"id":13}]`, `[{"id":15},{"id":14}]`, `[{"content":"missing ID"}]`, `[{"id":9007199254740992}]`} {
		f.json("/messages/backfill", body)
		env, res = call(t, cs, "beacon_search_messages", map[string]any{"afterId": 13, "limit": 2})
		if !res.IsError || env.Error == nil || env.Error.Code != codeInternal {
			t.Fatalf("accepted unsafe checkpoint for %s: %+v", body, env)
		}
	}
}
