// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"testing"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestResultResourceLink(t *testing.T) {
	s := &service{}
	env := &envelope{Status: "ok", Links: s.nodeLinks(nodeA)}
	res := toResult(env)
	if len(res.Content) != 2 {
		t.Fatalf("want text and resource link, got %d", len(res.Content))
	}
	link, ok := res.Content[1].(*sdk.ResourceLink)
	if !ok || link.URI != "beacon://nodes/"+nodeA || link.MIMEType != jsonT {
		t.Fatalf("unexpected resource link: %v", res.Content[1])
	}
	if res.StructuredContent == nil {
		t.Fatal("missing structured content")
	}
	env.Links["resource"] = "https://example.com/not-a-beacon-resource"
	if got := toResult(env); len(got.Content) != 1 {
		t.Fatal("unregistered URI advertised as resource")
	}
}
