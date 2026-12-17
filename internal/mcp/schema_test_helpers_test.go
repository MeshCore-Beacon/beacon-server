// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"encoding/json"
	"fmt"
	"testing"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

// outputCheck names the tool whose full output contract checkOutput applies.
type outputCheck struct{ name string }

func resolveOutput(name string) (*outputCheck, error) {
	if _, err := resolveOutputSchema(name); err != nil {
		return nil, err
	}
	return &outputCheck{name: name}, nil
}

func validateStructuredResult(check *outputCheck, result *sdk.CallToolResult) error {
	if check == nil || result == nil {
		return fmt.Errorf("missing result or schema")
	}
	body, ok := result.StructuredContent.(json.RawMessage)
	if !ok {
		return fmt.Errorf("missing structured JSON result")
	}
	return checkOutput(check.name, body)
}

func testTool(t *testing.T, name string) *tool {
	t.Helper()
	for _, candidate := range allTools() {
		if candidate.name == name {
			return candidate
		}
	}
	t.Fatalf("missing tool %s", name)
	return nil
}

func testWire(t *testing.T, input any) wireArgs {
	t.Helper()
	state, err := canonicalInput(input)
	if err != nil {
		t.Fatal(err)
	}
	return state
}
