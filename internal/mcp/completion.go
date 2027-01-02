// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"context"
	"slices"
	"strings"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/MeshCore-Beacon/beacon-server/internal/api"
)

const maxCompletions = 10

// complete suggests values for prompt arguments (area codes, node and observer names), and for the one part of
// a resource address that has a short list of values: the IATA code.
func (s *service) complete(ctx context.Context, req *sdk.CompleteRequest) (*sdk.CompleteResult, error) {
	out := &sdk.CompleteResult{Completion: sdk.CompletionResultDetails{Values: []string{}}}
	ref, name, value := req.Params.Ref, req.Params.Argument.Name, strings.TrimSpace(req.Params.Argument.Value)
	if ref == nil || len(value) > 64 {
		return out, nil
	}
	if ref.Type != "ref/prompt" && (ref.Type != "ref/resource" || name != "iata" || !strings.HasPrefix(ref.URI, "beacon://iatas/")) {
		return out, nil
	}
	// A list that cannot be read just gives no suggestions.
	var options []string
	switch name {
	case "iata":
		options, _ = s.iataCodes(ctx)
	case "area", "areaA", "areaB":
		codes, _ := s.iataCodes(ctx)
		slugs, _ := s.regionSlugs(ctx)
		options = append(codes, slugs...)
	case "node":
		options = s.names(ctx, api.EntityNode, value)
	case "observer", "observerA", "observerB":
		options = s.names(ctx, api.EntityObserver, value)
	}
	found := slices.DeleteFunc(options, func(o string) bool {
		return o == "" || !strings.HasPrefix(strings.ToLower(o), strings.ToLower(value))
	})
	slices.Sort(found)
	found = slices.Compact(found)
	out.Completion.HasMore = len(found) > maxCompletions
	out.Completion.Values = append(out.Completion.Values, found[:min(len(found), maxCompletions)]...)
	return out, nil
}

// names are the names of the nodes or observers that match text.
func (s *service) names(ctx context.Context, kind, text string) []string {
	// One letter matches most of the network; wait for a little more.
	if len(text) < 2 {
		return nil
	}
	found, _ := s.findEntities(ctx, kind, text, nil, maxLimit)
	names := make([]string, len(found.Items))
	for i, m := range found.Items {
		names[i] = cleanString(m.Name, 80)
	}
	return names
}
