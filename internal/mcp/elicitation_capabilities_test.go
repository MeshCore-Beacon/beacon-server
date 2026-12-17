// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"testing"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestFormElicitationCapabilities(t *testing.T) {
	for _, tc := range []struct {
		name string
		caps *sdk.ClientCapabilities
		want bool
	}{
		{"missing", nil, false},
		{"none", &sdk.ClientCapabilities{}, false},
		{"implicit form", &sdk.ClientCapabilities{Elicitation: &sdk.ElicitationCapabilities{}}, true},
		{"form", &sdk.ClientCapabilities{Elicitation: &sdk.ElicitationCapabilities{Form: &sdk.FormElicitationCapabilities{}}}, true},
		{"URL only", &sdk.ClientCapabilities{Elicitation: &sdk.ElicitationCapabilities{URL: &sdk.URLElicitationCapabilities{}}}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := supportsFormElicitation(tc.caps); got != tc.want {
				t.Fatalf("form support = %v, want %v", got, tc.want)
			}
		})
	}
}
