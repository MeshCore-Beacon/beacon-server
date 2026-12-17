// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"encoding/json"
	"testing"
)

func TestExactIntegerValidation(t *testing.T) {
	for _, raw := range []string{"1.00000000000000001", "9007199254740992", "9007199254740993", "1e999999999", "NaN", "1/2", "1e-999"} {
		if _, ok := exactInteger(json.Number(raw)); ok {
			t.Errorf("accepted %q", raw)
		}
	}
	for raw, want := range map[string]int64{"1.0": 1, "1e2": 100, "-2": -2, "9007199254740991": 9007199254740991} {
		if n, ok := exactInteger(json.Number(raw)); !ok || n != want {
			t.Errorf("%s: %d, %v", raw, n, ok)
		}
	}
	cs := connect(t, newTestServer(t, testConfig(t, nil), newFakeReads()).URL, "")
	for _, limit := range []json.Number{"1.00000000000000001", "9007199254740993"} {
		if env, _ := call(t, cs, "beacon_search_nodes", map[string]any{"limit": limit}); env.Error == nil || env.Error.Code != codeInvalidArgument {
			t.Fatalf("SDK accepted inexact limit %s: %+v", limit, env)
		}
	}
	if env, _ := call(t, cs, "beacon_get_node", map[string]any{"node": "   "}); env.Error == nil || env.Error.Message != "node must not be empty." {
		t.Fatalf("blank required argument: %+v", env)
	}
	for _, raw := range []any{json.Number("1.00000000000000001"), "9007199254740993"} {
		if _, err := paramString(Param{Name: "limit", Type: "integer"}, raw); err == nil {
			t.Fatalf("raw integer accepted: %v", raw)
		}
	}
	for _, raw := range []string{"NaN", "+Inf", "-Inf"} {
		if _, err := paramString(Param{Name: "value", Type: "number"}, raw); err == nil {
			t.Fatalf("raw number accepted: %v", raw)
		}
	}
	var obj map[string]any
	if err := decodeArguments([]byte(`null`), &obj); err == nil {
		t.Fatal("null accepted as an object")
	}
	if err := decodeArguments([]byte(`{"limit":1.00000000000000001}`), &obj); err != nil {
		t.Fatal(err)
	} else if _, err := paramString(Param{Name: "limit", Type: "integer"}, obj["limit"]); err == nil {
		t.Fatal("nested object rounded a fraction")
	}
}
