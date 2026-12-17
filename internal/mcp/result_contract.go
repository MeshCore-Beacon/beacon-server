// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
)

func allowsSummaryOnly(name string) bool {
	switch name {
	case "beacon_search_nodes", "beacon_search_observers", "beacon_search_packets", "beacon_get_network_breakdown":
		return true
	}
	return false
}

var resultErrorCodes = []string{codeInvalidArgument, codeNotFound, codeDeadlineExceeded, codeTooLarge, codeExhausted, codeUnavailable, codeInternal}

// envelopeSchema is the output schema every tool advertises. It is kept small
// because clients send every tool definition with each model request; the
// fields are described once, in the server instructions. checkResultContract
// enforces the status rules on every result; each tool's data model is
// checked against real tool output in tests (output_contract_test.go).
var envelopeSchema = map[string]any{
	"type":       "object",
	"properties": map[string]any{"status": map[string]any{"type": "string", "enum": []string{"ok", "not_found", "ambiguous", "error"}}},
	"required":   []string{"status"},
}

// checkResultContract enforces the status rules that the advertised schema
// leaves out. Messages name the violated rule only, never a result value.
func checkResultContract(name string, body json.RawMessage) error {
	var env struct {
		Status      string           `json:"status"`
		Summary     string           `json:"summary"`
		Reason      string           `json:"reason"`
		Data        json.RawMessage  `json:"data"`
		DataOmitted bool             `json:"dataOmitted"`
		Page        *pageInfo        `json:"page"`
		Candidates  []map[string]any `json:"candidates"`
		Error       *callError       `json:"error"`
	}
	if err := json.Unmarshal(body, &env); err != nil {
		return errors.New("result is not a JSON object")
	}
	hasData := len(env.Data) != 0 && string(env.Data) != "null"
	if env.Status != "error" && env.Error != nil {
		return fmt.Errorf("status %q carries an error", env.Status)
	}
	if env.Status != "ambiguous" && len(env.Candidates) != 0 {
		return fmt.Errorf("status %q carries candidates", env.Status)
	}
	if env.Status != "ok" && (hasData || env.DataOmitted) {
		return fmt.Errorf("status %q carries data", env.Status)
	}
	switch env.Status {
	case "ok":
		switch {
		case env.Summary == "":
			return errors.New("ok result without summary")
		case env.DataOmitted && (hasData || !allowsSummaryOnly(name)):
			return errors.New("dataOmitted is not valid here")
		case !env.DataOmitted && !hasData:
			return errors.New("ok result without data")
		}
	case "not_found":
		if env.Summary == "" {
			return errors.New("not_found result without summary")
		}
	case "ambiguous":
		if env.Summary == "" {
			return errors.New("ambiguous result without summary")
		}
		if len(env.Candidates) == 0 && env.Reason != "CHOICE_DECLINED" {
			return errors.New("ambiguous result without candidates")
		}
		for _, c := range env.Candidates {
			id, _ := c["id"].(string)
			hash, _ := c["packetHash"].(string)
			if id == "" && hash == "" {
				return errors.New("candidate without identity")
			}
		}
	case "error":
		if env.Error == nil || env.Error.Message == "" || !slices.Contains(resultErrorCodes, env.Error.Code) {
			return errors.New("error result without a known code and message")
		}
	default:
		return errors.New("unknown status")
	}
	if p := env.Page; p != nil && p.HasMore != (p.NextCursor != "") {
		return errors.New("page.hasMore and page.nextCursor disagree")
	}
	return nil
}
