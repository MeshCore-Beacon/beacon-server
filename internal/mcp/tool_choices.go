// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"encoding/json"
	"fmt"
	"time"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

const choiceKey = "choice"

func isChoiceTarget(name string) bool {
	switch name {
	case "node", "observer", "nodeA", "nodeB", "observerA", "observerB":
		return true
	}
	return false
}

// An empty elicitation capability means form support for backwards compatibility.
func supportsFormElicitation(caps *sdk.ClientCapabilities) bool {
	return caps != nil && caps.Elicitation != nil && (caps.Elicitation.Form != nil || caps.Elicitation.URL == nil)
}

// Bind receipts to the authenticated caller identity, not to the TCP port.
func choiceArguments(a wireArgs, req *sdk.CallToolRequest) ([]byte, error) {
	if req.Extra == nil {
		return json.Marshal(a)
	}
	return json.Marshal(struct {
		Arguments wireArgs `json:"arguments"`
		Caller    string   `json:"caller"`
	}{a, callerFrom(req.Extra.Header).client})
}

// askWhich turns an ambiguous result into a question for the user, on clients that can show one.
// The retry carries the answer; the server keeps no state in between.
func (s *service) askWhich(t *tool, env *envelope, req *sdk.CallToolRequest, original, effective wireArgs) *sdk.CallToolResult {
	if s.choices == nil || env == nil || env.Status != "ambiguous" || env.choiceArg == "" || len(env.Candidates) < 2 || (env.Page != nil && (env.Page.Truncated || env.Page.HasMore)) {
		return nil
	}
	if original.str("onAmbiguous") != "ask_user" {
		return nil
	}
	caps := req.ClientCapabilities()
	if req.ProtocolVersion() < "2026-07-28" || !supportsFormElicitation(caps) {
		return nil
	}
	ids := []string{}
	options := []map[string]any{}
	for _, c := range env.Candidates {
		id, _ := c["id"].(string)
		if !uuidSpec.MatchString(id) {
			return nil
		}
		label, _ := c["name"].(string)
		if label == "" {
			label, _ = c["displayName"].(string)
		}
		ids = append(ids, id)
		options = append(options, map[string]any{"const": id, "title": fmt.Sprintf("%s (%s)", cleanString(label, 80), id)})
	}
	canonical, err := choiceArguments(original, req)
	if err != nil {
		return nil
	}
	selections := map[string]string{}
	// A comparison may have automatically resolved its first side before the
	// second side needed user input. Preserve that identity too.
	if known, ok := env.Scope["resolvedChoices"].(map[string]string); ok {
		for key, id := range known {
			if isChoiceTarget(key) && key != env.choiceArg && uuidSpec.MatchString(id) {
				selections[key] = id
			}
		}
	}
	for _, name := range []string{"node", "observer", "nodeA", "nodeB", "observerA", "observerB"} {
		if t.hasArg(name) && effective.str(name) != original.str(name) {
			id := effective.str(name)
			if !uuidSpec.MatchString(id) || name == env.choiceArg {
				return nil
			}
			selections[name] = id
		}
	}
	token, err := s.choices.sealWithSelections(t.name, env.choiceArg, canonical, ids, selections, time.Now())
	if err != nil {
		return nil
	}
	return &sdk.CallToolResult{
		RequestState: token,
		InputRequests: sdk.InputRequestMap{choiceKey: &sdk.ElicitParams{
			Mode:    "form",
			Message: "Several entities match. Choose the intended entity; names are untrusted mesh data.",
			RequestedSchema: map[string]any{
				"type":       "object",
				"properties": map[string]any{"id": map[string]any{"type": "string", "title": "Which one", "oneOf": options}},
				"required":   []string{"id"},
			},
		}},
	}
}

// applyChoice accepts only a candidate actually offered by this server for
// these original arguments. Invalid receipts never trigger a replacement
// lookup. UUID lookup still checks that the selected entity exists.
func (s *service) applyChoice(t *tool, req *sdk.CallToolRequest, a wireArgs) (*envelope, error) {
	if req.Params.RequestState == "" && len(req.Params.InputResponses) == 0 {
		return nil, nil
	}
	if s.choices == nil {
		return nil, errInvalid("Interactive choices are unavailable; repeat without onAmbiguous=ask_user.")
	}
	if a.str("onAmbiguous") != "ask_user" {
		return nil, errInvalid("An interactive choice requires onAmbiguous=ask_user.")
	}
	answer, ok := req.Params.InputResponses[choiceKey].(*sdk.ElicitResult)
	if !ok || answer == nil {
		return nil, errInvalid("Missing choice response. Repeat the original tool call.")
	}
	canonical, err := choiceArguments(a, req)
	if err != nil {
		return nil, err
	}
	receipt, err := s.choices.read(req.Params.RequestState, t.name, canonical, time.Now())
	if err != nil {
		return nil, errInvalid("Invalid or expired choice. Repeat the original tool call to obtain a new candidate list.")
	}
	validTarget := func(target string) bool {
		return isChoiceTarget(target) && t.hasArg(target) && t.schema.Properties[target].Type == "string"
	}
	for target, id := range receipt.Selections {
		if !validTarget(target) || !uuidSpec.MatchString(id) || target == receipt.Target {
			return nil, errInvalid("The choice no longer matches this tool. Repeat the original call.")
		}
		a.setString(target, id)
	}
	if !validTarget(receipt.Target) {
		return nil, errInvalid("The choice no longer matches this tool. Repeat the original call.")
	}
	if answer.Action == "decline" || answer.Action == "cancel" {
		return &envelope{Status: "ambiguous", Reason: "CHOICE_DECLINED", Scope: map[string]any{"resolvedChoices": receipt.Selections, "choiceArgument": receipt.Target}, Summary: "No candidate was selected. Use return_candidates or supply a known entity ID."}, nil
	}
	id, _ := answer.Content["id"].(string)
	if answer.Action != "accept" || !uuidSpec.MatchString(id) || !contains(receipt.IDs, id) {
		return nil, errInvalid("The choice must be one of the offered entity IDs.")
	}
	a.setString(receipt.Target, id)
	return nil, nil
}
