// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"context"
	"strconv"
	"strings"
)

func apiTools() []*tool {
	list := newTool("beacon_list_operations", "List API operations", "List public read operation IDs or inspect one operation's parameters.",
		func(_ context.Context, s *service, a *listOperationsInput) (*envelope, error) {
			if id := a.Operation; id != "" {
				op, ok := s.ops[id]
				if !ok {
					return &envelope{Status: "not_found", Summary: "There is no operation " + quote(id) + ". Call beacon_list_operations with no arguments to see them."}, nil
				}
				// The raw REST schema can allow a higher limit than MCP. Describe the
				// effective contract without mutating the shared operation catalogue.
				copyOp := *op
				copyOp.Params = append([]Param(nil), op.Params...)
				for i := range copyOp.Params {
					p := &copyOp.Params[i]
					if p.Name == "limit" && (p.Max == nil || *p.Max > float64(maxOperationLimit)) {
						p.UpstreamMax = p.Max
						max := float64(maxOperationLimit)
						p.Max = &max
						p.Description += " MCP limit: 50; use cursor where supported."
					}
				}
				return &envelope{Data: copyOp, Summary: op.ID + ": " + op.Summary}, nil
			}
			group := strings.ToLower(a.Group)
			rows := []operationListEntry{}
			for _, id := range sortedOperationIDs(s.ops) {
				if group != "" && !strings.HasPrefix(id, group+".") {
					continue
				}
				rows = append(rows, operationListEntry{ID: id, Summary: s.ops[id].Summary})
			}
			if len(rows) == 0 {
				return &envelope{Status: "not_found", Summary: "No operations in group " + quote(group) + "."}, nil
			}
			return &envelope{Data: rows, Summary: strconv.Itoa(len(rows)) + " operation(s). Pass one as operation to see its parameters."}, nil
		})
	// call_operation takes a free-form object, so it declares its own schema.
	call := newTool("beacon_call_operation", "Call an API operation", "Sanitized REST representation: epoch-ms, clipped strings and at most 50 list rows; see beacon_list_operations.",
		func(ctx context.Context, s *service, a *callOperationInput) (*envelope, error) {
			op, ok := s.ops[a.Operation]
			if !ok {
				return &envelope{Status: "not_found", Summary: "There is no operation " + quote(a.Operation) + ". Call beacon_list_operations to see them."}, nil
			}
			params := map[string]any{}
			if len(a.Parameters) != 0 {
				if err := decodeArguments(a.Parameters, &params); err != nil {
					return nil, errInvalid("parameters must be an object.")
				}
			}
			path, query, err := op.build(params)
			if err != nil {
				return nil, err
			}
			if op.ID == "messages.list" {
				id, hash := query.Get("channelID"), query.Get("channelHash")
				if id != "" && hash != "" {
					return nil, errInvalid("Give channelID or channelHash, not both.")
				}
				if id != "" {
					n, err := strconv.ParseInt(id, 10, 32)
					if err != nil || n <= 0 {
						return nil, errInvalid("channelID must be a positive 32-bit integer.")
					}
				}
				if hash != "" && (len(hash) != 2 || !hexSpec.MatchString(hash)) {
					return nil, errInvalid("channelHash must be one hex byte.")
				}
			}
			if err := s.validateAreaQuery(ctx, query); err != nil {
				return nil, err
			}
			switch op.ID {
			case "routes.carriers":
				if err := s.validateAreaSides(ctx, strings.ToUpper(query.Get("fromIata")), strings.ToUpper(query.Get("toIata")), true); err != nil {
					return nil, err
				}
			case "routes.crossings":
				if err := s.validateAreaSides(ctx, strings.ToUpper(query.Get("sideA")), strings.ToUpper(query.Get("sideB")), false); err != nil {
					return nil, err
				}
			case "routes.cross":
				if query.Get("iatas") == "" && query.Get("fromIata") != "" && query.Get("toIata") != "" {
					if err := s.validateAreaCodes(ctx, query.Get("fromIata")+","+query.Get("toIata"), false); err != nil {
						return nil, err
					}
				}
			case "routes.evidence", "iatas.get", "iatas.border":
				code, _ := params["iata"].(string)
				if err := s.validateAreaCodes(ctx, code, false); err != nil {
					return nil, err
				}
			}
			raw, err := s.get(ctx, path, query)
			if err != nil {
				return nil, err
			}
			sh, err := shapeFor(ctx, raw, true)
			if err != nil {
				return nil, err
			}
			env := &envelope{Scope: map[string]any{"operation": op.ID, "effectiveQuery": query}, Summary: op.Summary}
			if sh.value == nil {
				if op.ID == "iatas.border" && len(raw) == 0 {
					env.Status = "not_found"
					env.Summary = "No border is configured for this area."
					return env, nil
				}
				return nil, &callError{Code: codeInternal, Message: "The operation returned no JSON data."}
			}
			data := sh.value
			// A paged answer keeps its own cursor fields; only a bare list is cut here.
			if list, page := truncateList(data, maxOperationLimit); page != nil {
				data, env.Page = list, page
				env.Notes = append(env.Notes, "The list was cut at "+strconv.Itoa(maxOperationLimit)+" rows. Narrow the filters to see the rest.")
			}
			env.Data = data
			env.Notes = sh.appendNotes(env.Notes)
			return env, nil
		})
	return []*tool{list, call}
}

// operationListEntry is one row of beacon_list_operations.
type operationListEntry struct {
	ID      string `json:"id"`
	Summary string `json:"summary"`
}
