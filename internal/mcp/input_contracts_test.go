// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"context"
	_ "embed"
	"encoding/json"
	"reflect"
	"slices"
	"testing"
)

// Baseline: f1f30fe, immediately before the contract-hardening review.
// Descriptions, field order and the newly added minLength for required
// strings are deliberately excluded; all pre-existing bounds are retained.
//
//go:embed testdata/input_contracts.json
var inputContractsJSON []byte

func TestWireInputContracts(t *testing.T) {
	var expected map[string]map[string]any
	if err := json.Unmarshal(inputContractsJSON, &expected); err != nil {
		t.Fatal(err)
	}
	cs := connect(t, newTestServer(t, testConfig(t, nil), newFakeReads()).URL, "")
	list, err := cs.ListTools(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, tool := range list.Tools {
		want, ok := expected[tool.Name]
		if !ok {
			t.Fatalf("unexpected tool %s", tool.Name)
		}
		raw, err := json.Marshal(tool.InputSchema)
		if err != nil {
			t.Fatal(err)
		}
		var actual map[string]any
		if err := json.Unmarshal(raw, &actual); err != nil {
			t.Fatal(err)
		}
		required := []string{}
		if values, ok := actual["required"].([]any); ok {
			for _, value := range values {
				required = append(required, value.(string))
			}
		}
		slices.Sort(required)
		req := make([]any, len(required))
		for i, value := range required {
			req[i] = value
		}
		actual["required"] = req
		props, ok := actual["properties"].(map[string]any)
		if !ok {
			t.Fatalf("%s: missing properties", tool.Name)
		}
		for name, property := range props {
			p := property.(map[string]any)
			if slices.Contains(required, name) && p["type"] == "string" && p["minLength"] != float64(1) {
				t.Errorf("%s.%s: required string must be nonempty", tool.Name, name)
			}
			for key := range p {
				switch key {
				case "type", "enum", "minimum", "maximum", "maxLength", "maxProperties", "x-mcp-header":
				default:
					delete(p, key)
				}
			}
		}
		// jsonschema-go can serialize a false schema as {"not":{}}.
		// Both representations prohibit unknown arguments.
		additional := actual["additionalProperties"]
		if reflect.DeepEqual(additional, map[string]any{"not": map[string]any{}}) {
			additional = false
		}
		contract := map[string]any{"type": actual["type"], "additionalProperties": additional, "required": actual["required"], "properties": props}
		if !reflect.DeepEqual(contract, want) {
			got, _ := json.Marshal(contract)
			expected, _ := json.Marshal(want)
			t.Errorf("%s input contract changed:\n got %s\nwant %s", tool.Name, got, expected)
		}
		delete(expected, tool.Name)
	}
	if len(expected) != 0 {
		t.Fatalf("missing tools: %v", expected)
	}
}
