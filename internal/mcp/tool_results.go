// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"encoding/json"
	"fmt"
	"strings"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

// toResult renders the envelope as structured content plus the same JSON as text, for clients that
// read only text. Oversized results are compacted without advancing past omitted rows.
func toResult(env *envelope) *sdk.CallToolResult {
	body, err := json.Marshal(env)
	if err != nil {
		env = &envelope{Status: "error", Error: &callError{Code: codeInternal, Message: "The server could not encode this result."}}
		body, _ = json.Marshal(env)
	} else if len(body) > resultMaxBytes {
		if compacted := compactOversizedResult(env); compacted != nil {
			env, body = compacted, nil
			body, _ = json.Marshal(env)
		}
		if len(body) == 0 || len(body) > resultMaxBytes {
			env = &envelope{Status: "error", Error: &callError{Code: codeTooLarge,
				Message: "The result cannot safely be reduced within the response budget. Lower the limit, narrow the area or time range, or use detail=concise. No continuation was advanced."}}
			body, _ = json.Marshal(env)
		}
	}
	content := []sdk.Content{&sdk.TextContent{Text: string(body)}}
	if env.Status == "ok" {
		if uri, ok := env.Links["resource"].(string); ok {
			for _, route := range resourceRoutes {
				if route.pattern.MatchString(uri) {
					content = append(content, &sdk.ResourceLink{URI: uri, Name: route.name, Title: route.title, Description: route.desc, MIMEType: jsonT})
					break
				}
			}
		}
	}
	return &sdk.CallToolResult{
		Content:           content,
		StructuredContent: json.RawMessage(body),
		IsError:           env.Status == "error",
	}
}

// respondList shapes a REST list answer (a page object or a bare array) into an envelope.
func respondList(raw json.RawMessage, a listOptions, scope map[string]any, what string) (*envelope, error) {
	if len(strings.TrimSpace(string(raw))) == 0 {
		return nil, &callError{Code: codeInternal, Message: "The server returned an empty body instead of a list."}
	}
	sh, err := shape(raw, a.detailed())
	if err != nil {
		return nil, err
	}
	rows, page, err := checkedList(sh.value, false)
	if err != nil {
		return nil, err
	}
	var items any = rows
	if page == nil {
		items, page = truncateList(rows, a.limit())
	}
	env := &envelope{Data: items, Page: page, Scope: scope}
	n := count(items)
	env.Summary = fmt.Sprintf("%d %s", n, what)
	switch {
	case page != nil && page.HasMore:
		env.Summary += "; more are available with page.nextCursor"
	case page != nil && page.Truncated:
		env.Summary += "; the list was cut at the limit, so narrow the filters to see the rest"
	}
	env.Notes = sh.appendNotes(env.Notes)
	return env, nil
}

// respondOne shapes a single REST object into an envelope.
func respondOne(raw json.RawMessage, detailed bool, scope map[string]any, summary string) (*envelope, error) {
	sh, err := shape(raw, detailed)
	if err != nil {
		return nil, err
	}
	data, ok := sh.value.(map[string]any)
	if !ok || len(data) == 0 {
		return nil, &callError{Code: codeInternal, Message: "The server returned a missing or malformed object."}
	}
	env := &envelope{Data: data, Scope: scope, Summary: summary}
	env.Notes = sh.appendNotes(env.Notes)
	return env, nil
}

// compactOversizedResult first removes bulky optional fields and clips long
// prose. It never removes rows, identity fields, cursor keys or checkpoints
// from a pageable/backfill result. Return nil when no safe reduction fits.
func compactOversizedResult(env *envelope) *envelope {
	if env.Status != "ok" || env.Data == nil {
		return nil
	}
	copyEnv := *env
	copyEnv.Notes = append(append([]string(nil), env.Notes...), "Response size budget: long text and bulky optional fields may be omitted or shortened. Request fewer rows or a narrower window for full details.")
	copyEnv.Data = compactResultData("", env.Data)
	if body, err := json.Marshal(&copyEnv); err == nil && len(body) <= resultMaxBytes {
		return &copyEnv
	}
	// A completed stats window can return its existing summary without the
	// time buckets; never change the statistics or invent a new aggregate.
	if data, ok := copyEnv.Data.(map[string]any); ok && data["summary"] != nil && data["coverage"] != nil {
		if _, ok := data["hours"].([]any); ok {
			delete(data, "hours")
			data["seriesIncluded"] = false
			copyEnv.Notes = append(copyEnv.Notes, "Time buckets were omitted to fit the result budget. The window summary and coverage are unchanged.")
			if body, err := json.Marshal(&copyEnv); err == nil && len(body) <= resultMaxBytes {
				return &copyEnv
			}
		}
	}
	// Only lists with no pagination contract or replay checkpoint may be
	// shortened locally. A paged result must be retried with a smaller limit.
	if env.Page != nil || env.Scope["nextAfterId"] != nil || env.Scope["continuationAvailable"] != nil {
		return nil
	}
	rows, ok := copyEnv.Data.([]any)
	if !ok {
		return nil
	}
	for n := len(rows) / 2; n > 0; n /= 2 {
		copyEnv.Data = rows[:n]
		copyEnv.Page = &pageInfo{Truncated: true, ReturnedCount: ptr(n)}
		copyEnv.Summary = fmt.Sprintf("%d of %d returned rows shown; response size limit. Narrow filters to retrieve the omitted rows.", n, len(rows))
		if body, err := json.Marshal(&copyEnv); err == nil && len(body) <= resultMaxBytes {
			return &copyEnv
		}
	}
	return nil
}

func compactResultData(key string, value any) any {
	switch v := value.(type) {
	case map[string]any:
		out := make(map[string]any, len(v))
		for k, child := range v {
			switch k {
			case "rawPayload", "parsedPayload", "metadata", "statusMetadata", "meshmapper", "neighborIds":
				continue
			}
			out[k] = compactResultData(k, child)
		}
		return out
	case []any:
		out := make([]any, len(v))
		for i, child := range v {
			out[i] = compactResultData(key, child)
		}
		return out
	case string:
		switch key {
		case "content", "description", "summary":
			return clipText(v, conciseStringMax)
		}
	}
	return value
}
