// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"fmt"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

// register adds one fully typed tool with read-only annotations.
func (s *service) register(t *tool) (err error) {
	// SDK registration panics for invalid static schemas. A programming error
	// in MCP must not take down Beacon Core.
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("mcp: registering %s: %v", t.name, p)
		}
	}()
	if t.err != nil {
		return fmt.Errorf("mcp: invalid schema for %s: %w", t.name, t.err)
	}
	closed := false
	t.register(s, &sdk.Tool{
		Name: t.name, Title: t.title, Description: t.desc,
		InputSchema: t.schema, OutputSchema: envelopeSchema,
		Annotations: &sdk.ToolAnnotations{ReadOnlyHint: true, IdempotentHint: true, OpenWorldHint: &closed},
	})
	s.tools = append(s.tools, t)
	return nil
}

func (s *service) registerTools() error {
	for _, t := range allTools() {
		if err := s.register(t); err != nil {
			return err
		}
	}
	return nil
}

func allTools() []*tool {
	var all []*tool
	for _, group := range [][]*tool{networkTools(), entityTools(), trafficTools(), moreTools(), apiTools()} {
		all = append(all, group...)
	}
	return all
}
