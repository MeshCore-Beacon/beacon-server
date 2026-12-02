// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/MeshCore-Beacon/beacon-server/internal/metrics"
)

const (
	defaultLimit = 20
	maxLimit     = 50
)

// arg describes one tool argument; the input schema and the validation both come from it.
type arg struct {
	name     string
	kind     string // string, integer or boolean
	desc     string
	enum     []string
	required bool
	min, max int // integers only; both zero means unbounded
}

// maxLen bounds a string argument. A cursor wraps a REST cursor of up to 512 bytes in base64.
func (a arg) maxLen() int {
	if a.name == "cursor" {
		return maxCursorLen
	}
	return 256
}

const maxCursorLen = 1024

// tool is one MCP tool: its arguments and the function that answers it.
type tool struct {
	name  string
	title string
	desc  string
	args  []arg
	run   func(ctx context.Context, s *service, a args) (*envelope, error)
}

// args are a call's validated arguments.
type args map[string]any

func (a args) str(name string) string {
	v, _ := a[name].(string)
	return strings.TrimSpace(v)
}

func (a args) has(name string) bool { _, ok := a[name]; return ok }

func (a args) integer(name string, def int) int {
	if v, ok := a[name].(int); ok {
		return v
	}
	return def
}

func (a args) boolean(name string) (value, set bool) {
	v, ok := a[name].(bool)
	return v, ok
}

func (a args) detailed() bool { return a.str("detail") == "detailed" }

func (a args) limit() int { return a.integer("limit", defaultLimit) }

// Arguments shared by many tools.
var (
	argDetail = arg{name: "detail", kind: "string", enum: []string{"concise", "detailed"},
		desc: "concise (default), or detailed for every field with raw epoch-ms times."}
	argLimit    = arg{name: "limit", kind: "integer", min: 1, max: maxLimit, desc: "Rows, 1-50. Default 20."}
	argCursor   = arg{name: "cursor", kind: "string", desc: "page.nextCursor from the previous call, for the next page."}
	argIATA     = arg{name: "iata", kind: "string", desc: "Area: IATA code(s), comma-separated, e.g. YOW. Give iata or region, not both."}
	argRegion   = arg{name: "region", kind: "string", desc: "Area: region slug from beacon_list_areas."}
	argSince    = arg{name: "since", kind: "string", desc: "Window start: an age (24h, 7d), a date or an ISO 8601 time."}
	argUntil    = arg{name: "until", kind: "string", desc: "Window end, same formats. Default now."}
	argNode     = arg{name: "node", kind: "string", required: true, desc: "Node UUID, name, or public key (or a hex prefix of 6+)."}
	argObserver = arg{name: "observer", kind: "string", required: true, desc: "Observer UUID or display name."}
)

// regionId is left out: the slug does the same job and every argument costs each client tokens.
var areaArgs = []arg{argIATA, argRegion}

func with(base []arg, more ...arg) []arg {
	return append(append([]arg{}, base...), more...)
}

func (t *tool) inputSchema() map[string]any {
	props := map[string]any{}
	required := []string{}
	for _, a := range t.args {
		p := map[string]any{"type": a.kind, "description": a.desc}
		if a.kind == "object" {
			p["additionalProperties"] = true
		}
		if len(a.enum) > 0 {
			p["enum"] = a.enum
		}
		if a.kind == "integer" && (a.min != 0 || a.max != 0) {
			p["minimum"] = a.min
			if a.max != 0 {
				p["maximum"] = a.max
			}
		}
		props[a.name] = p
		if a.required {
			required = append(required, a.name)
		}
	}
	return map[string]any{"type": "object", "properties": props, "required": required, "additionalProperties": false}
}

// envelopeSchema is the output schema every tool shares. It is kept small because clients send every
// tool definition with each model request; the fields are described once, in the server instructions.
var envelopeSchema = map[string]any{
	"type":       "object",
	"properties": map[string]any{"status": map[string]any{"type": "string", "enum": []string{"ok", "not_found", "ambiguous", "error"}}},
	"required":   []string{"status"},
}

// parse checks raw arguments against the tool's declared ones.
func (t *tool) parse(raw json.RawMessage) (args, error) {
	in := map[string]any{}
	if len(raw) > 0 && string(raw) != "null" {
		if err := json.Unmarshal(raw, &in); err != nil {
			return nil, errInvalid("Arguments must be a JSON object.")
		}
	}
	known := map[string]arg{}
	for _, a := range t.args {
		known[a.name] = a
	}
	out := args{}
	for name, v := range in {
		spec, ok := known[name]
		if !ok {
			return nil, errInvalid("%s has no argument %q.", t.name, name)
		}
		if v == nil {
			continue
		}
		switch spec.kind {
		case "integer":
			f, ok := v.(float64)
			if s, isStr := v.(string); isStr {
				parsed, err := strconv.ParseFloat(strings.TrimSpace(s), 64)
				f, ok = parsed, err == nil
			}
			if !ok || f != math.Trunc(f) || math.Abs(f) > 1<<53 {
				return nil, errInvalid("%s must be a whole number.", name)
			}
			n := int(f)
			if (spec.min != 0 || spec.max != 0) && (n < spec.min || spec.max != 0 && n > spec.max) {
				if spec.max != 0 {
					return nil, errInvalid("%s must be between %d and %d.", name, spec.min, spec.max)
				}
				return nil, errInvalid("%s must be at least %d.", name, spec.min)
			}
			out[name] = n
		case "boolean":
			b, ok := v.(bool)
			if s, isStr := v.(string); isStr && (s == "true" || s == "false") {
				b, ok = s == "true", true
			}
			if !ok {
				return nil, errInvalid("%s must be true or false.", name)
			}
			out[name] = b
		case "object":
			obj, ok := objectArg(v)
			if !ok {
				return nil, errInvalid("%s must be an object.", name)
			}
			if len(obj) > 40 {
				return nil, errInvalid("%s has too many entries.", name)
			}
			out[name] = obj
		default:
			s, ok := v.(string)
			if !ok {
				return nil, errInvalid("%s must be a string.", name)
			}
			if max := spec.maxLen(); len(s) > max {
				return nil, errInvalid("%s is too long.", name)
			}
			s = strings.TrimSpace(s)
			if s == "" {
				continue
			}
			if len(spec.enum) > 0 && !contains(spec.enum, s) {
				return nil, errInvalid("%s must be one of: %s.", name, strings.Join(spec.enum, ", "))
			}
			out[name] = s
		}
	}
	for _, a := range t.args {
		if a.required && !out.has(a.name) {
			return nil, errInvalid("%s needs %q.", t.name, a.name)
		}
	}
	return out, nil
}

func contains(list []string, s string) bool {
	for _, x := range list {
		if x == s {
			return true
		}
	}
	return false
}

// register adds the tool to the server with read-only annotations.
func (s *service) register(t *tool) {
	closed := false
	s.server.AddTool(&sdk.Tool{
		Name: t.name, Title: t.title, Description: t.desc,
		InputSchema: t.inputSchema(), OutputSchema: envelopeSchema,
		Annotations: &sdk.ToolAnnotations{ReadOnlyHint: true, IdempotentHint: true, OpenWorldHint: &closed},
	}, func(ctx context.Context, req *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
		return s.callTool(ctx, t, req), nil
	})
	s.tools = append(s.tools, t)
}

// callTool runs one tool call inside its limits and turns the outcome into a result. Failures come
// back as results with isError, so the model can read them and try again.
func (s *service) callTool(ctx context.Context, t *tool, req *sdk.CallToolRequest) *sdk.CallToolResult {
	start := time.Now()
	c := caller{name: "public"}
	if req.Extra != nil {
		c = callerFrom(req.Extra.Header)
	}
	raw, answered := chosen(t, req)
	env, err := s.runTool(ctx, t, c, raw)
	if err == nil && !answered {
		if ask := askWhich(t, env, req); ask != nil {
			metrics.MCPToolCalls.WithLabelValues(t.name, "asked").Inc()
			return ask
		}
	}
	outcome := "ok"
	if err != nil {
		var ce *callError
		if !errors.As(err, &ce) {
			ce = &callError{Code: codeInternal, Message: "The server could not answer this request."}
			if errors.Is(err, context.DeadlineExceeded) {
				ce = &callError{Code: codeDeadlineExceeded, Message: "This took too long. Ask for a shorter time range or a smaller area."}
			}
			slog.Error("mcp: tool failed", "component", "mcp", "tool", t.name, "error", err)
		}
		if ce.Code == codeNotFound {
			env, outcome = &envelope{Status: "not_found", Summary: ce.Message}, "not_found"
		} else {
			env, outcome = &envelope{Status: "error", Error: ce}, ce.Code
		}
	} else if env.Status != "ok" {
		outcome = env.Status
	}
	elapsed := time.Since(start)
	metrics.MCPToolCalls.WithLabelValues(t.name, outcome).Inc()
	metrics.MCPToolDuration.WithLabelValues(t.name).Observe(elapsed.Seconds())
	slog.Info("mcp: tool call", "component", "mcp", "tool", t.name, "caller", c.name, "outcome", outcome,
		"duration_ms", float64(elapsed)/float64(time.Millisecond))
	return toResult(env)
}

func (s *service) runTool(ctx context.Context, t *tool, c caller, raw json.RawMessage) (*envelope, error) {
	a, err := t.parse(raw)
	if err != nil {
		return nil, err
	}
	leave, ok := s.gate.enter(c.client)
	if !ok {
		return nil, &callError{Code: codeExhausted, Message: "Too many requests are running. Retry in a moment.", RetryAfter: 2}
	}
	defer leave()
	ctx, cancel := withBudget(ctx, c)
	defer cancel()
	env, err := t.run(ctx, s, a)
	if err != nil {
		if ctx.Err() == context.DeadlineExceeded {
			return nil, &callError{Code: codeDeadlineExceeded, Message: "This took too long. Ask for a shorter time range or a smaller area."}
		}
		return nil, err
	}
	if env.Status == "" {
		env.Status = "ok"
	}
	return env, nil
}

// toResult renders the envelope as structured content plus the same JSON as text, for clients that
// read only text. An oversized answer is replaced by an error that says how to ask for less.
func toResult(env *envelope) *sdk.CallToolResult {
	body, err := json.Marshal(env)
	if err != nil || len(body) > resultMaxBytes {
		env = &envelope{Status: "error", Error: &callError{Code: codeTooLarge,
			Message: "The result is too large to return. Lower the limit, narrow the area or time range, or use detail=concise."}}
		body, _ = json.Marshal(env)
	}
	return &sdk.CallToolResult{
		Content:           []sdk.Content{&sdk.TextContent{Text: string(body)}},
		StructuredContent: json.RawMessage(body),
		IsError:           env.Status == "error",
	}
}

// area turns the area arguments into query parameters and a scope note.
func area(a args, q url.Values, scope map[string]any) error {
	given := 0
	for _, n := range []string{"iata", "region"} {
		if a.has(n) {
			given++
		}
	}
	if given > 1 {
		return errInvalid("Give iata or region, not both.")
	}
	if v := a.str("iata"); v != "" {
		codes := []string{}
		for _, part := range strings.Split(v, ",") {
			code := strings.ToUpper(strings.TrimSpace(part))
			if code == "" {
				continue
			}
			if !iataCode.MatchString(code) {
				return errInvalid("%q is not an IATA code. Use beacon_list_areas to see valid codes.", part)
			}
			codes = append(codes, code)
		}
		if len(codes) > 50 {
			return errInvalid("Give at most 50 IATA codes.")
		}
		q.Set("iatas", strings.Join(codes, ","))
		scope["iata"] = codes
	}
	if v := a.str("region"); v != "" {
		q.Set("region", v)
		scope["region"] = v
	}
	if given == 0 {
		scope["area"] = "all areas on this server"
	}
	return nil
}

var (
	iataCode = regexp.MustCompile(`^[A-Z0-9]{2,8}$`)
	ageSpec  = regexp.MustCompile(`^(\d{1,5})(m|h|d|w)$`)
	uuidSpec = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`)
	hexSpec  = regexp.MustCompile(`^[0-9a-fA-F]+$`)
	// fieldName is a JSON field name a caller may ask for by name.
	fieldName = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9]{0,39}$`)
)

// parseWhen reads an age (24h, 7d), a date or an ISO 8601 time as epoch milliseconds.
func parseWhen(name, v string, now time.Time) (int64, error) {
	if m := ageSpec.FindStringSubmatch(strings.ToLower(v)); m != nil {
		n, _ := strconv.Atoi(m[1])
		unit := map[string]time.Duration{"m": time.Minute, "h": time.Hour, "d": 24 * time.Hour, "w": 7 * 24 * time.Hour}[m[2]]
		return now.Add(-time.Duration(n) * unit).UnixMilli(), nil
	}
	for _, layout := range []string{time.RFC3339, "2006-01-02T15:04:05", "2006-01-02T15:04", "2006-01-02"} {
		if t, err := time.Parse(layout, v); err == nil {
			return t.UnixMilli(), nil
		}
	}
	return 0, errInvalid("%s must be an age such as 24h or 7d, a date such as 2026-01-31, or an ISO 8601 time.", name)
}

// window reads since and until. A missing since falls back to defSince ago; zero leaves it unset.
func window(a args, q url.Values, scope map[string]any, defSince time.Duration, needBoth bool) error {
	now := time.Now()
	var since, until int64
	if v := a.str("since"); v != "" {
		ms, err := parseWhen("since", v, now)
		if err != nil {
			return err
		}
		since = ms
	} else if defSince > 0 {
		since = now.Add(-defSince).UnixMilli()
	}
	if v := a.str("until"); v != "" {
		ms, err := parseWhen("until", v, now)
		if err != nil {
			return err
		}
		until = ms
	} else if needBoth {
		until = now.UnixMilli()
	}
	if since != 0 && until != 0 && since >= until {
		return errInvalid("since must be earlier than until.")
	}
	if since != 0 {
		q.Set("since", strconv.FormatInt(since, 10))
		scope["since"] = time.UnixMilli(since).UTC().Format(time.RFC3339)
	}
	if until != 0 {
		q.Set("until", strconv.FormatInt(until, 10))
		scope["until"] = time.UnixMilli(until).UTC().Format(time.RFC3339)
	}
	return nil
}

func encodeCursor(key, value string) string {
	return base64.RawURLEncoding.EncodeToString([]byte(key + "=" + value))
}

// applyCursor puts a cursor from a previous page back into the query. Only the paging parameters
// this server hands out are accepted, so a cursor cannot smuggle in other filters.
func applyCursor(a args, q url.Values) error {
	token := a.str("cursor")
	if token == "" {
		return nil
	}
	raw, err := base64.RawURLEncoding.DecodeString(token)
	key, value, ok := strings.Cut(string(raw), "=")
	if err != nil || !ok || value == "" || len(value) > 700 || (key != "cursor" && key != "pageCursor") {
		return errInvalid("cursor is not valid. Pass page.nextCursor from the previous call unchanged.")
	}
	q.Set(key, value)
	return nil
}

// respondList shapes a REST list answer (a page object or a bare array) into an envelope.
func respondList(raw json.RawMessage, a args, scope map[string]any, what string) (*envelope, error) {
	sh, err := shape(raw, a.detailed())
	if err != nil {
		return nil, err
	}
	items, page, paged := splitPage(sh.value)
	if !paged {
		items, page = truncateList(items, a.limit())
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
	if sh.userText {
		env.Notes = append(env.Notes, untrustedNote)
	}
	return env, nil
}

// respondOne shapes a single REST object into an envelope.
func respondOne(raw json.RawMessage, a args, scope map[string]any, summary string) (*envelope, error) {
	sh, err := shape(raw, a.detailed())
	if err != nil {
		return nil, err
	}
	env := &envelope{Data: sh.value, Scope: scope, Summary: summary}
	if sh.userText {
		env.Notes = append(env.Notes, untrustedNote)
	}
	return env, nil
}

// registerTools adds every tool in a fixed order, so the list is the same for every client.
func (s *service) registerTools() {
	for _, t := range allTools() {
		s.register(t)
	}
}

func allTools() []*tool {
	var all []*tool
	for _, group := range [][]*tool{networkTools(), entityTools(), trafficTools(), moreTools(), apiTools()} {
		all = append(all, group...)
	}
	return all
}

const choiceKey = "choice"

// askWhich turns an ambiguous result into a question for the user, on clients that can show one.
// The retry carries the answer; the server keeps no state in between.
func askWhich(t *tool, env *envelope, req *sdk.CallToolRequest) *sdk.CallToolResult {
	if env == nil || env.Status != "ambiguous" || env.choiceArg == "" || len(env.Candidates) < 2 {
		return nil
	}
	caps := req.ClientCapabilities()
	if req.ProtocolVersion() < "2026-07-28" || caps == nil || caps.Elicitation == nil {
		return nil
	}
	ids := []string{}
	lines := []string{}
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
		lines = append(lines, fmt.Sprintf("%s (%s)", quote(label), id))
	}
	return &sdk.CallToolResult{
		RequestState: env.choiceArg,
		InputRequests: sdk.InputRequestMap{choiceKey: &sdk.ElicitParams{
			Mode:    "form",
			Message: "Several match. Which one do you mean?\n" + strings.Join(lines, "\n"),
			RequestedSchema: map[string]any{
				"type":       "object",
				"properties": map[string]any{"id": map[string]any{"type": "string", "title": "Which one", "enum": ids}},
				"required":   []string{"id"},
			},
		}},
	}
}

// chosen applies the user's answer to an earlier question. The answer and the echoed state both come
// from the client, so the state must name one of this tool's string arguments and the answer must be
// a UUID; the tool then looks that ID up like any other.
func chosen(t *tool, req *sdk.CallToolRequest) (json.RawMessage, bool) {
	raw := req.Params.Arguments
	answer, ok := req.Params.InputResponses[choiceKey].(*sdk.ElicitResult)
	if !ok || answer == nil {
		return raw, false
	}
	// From here the question has been asked once; never ask again in this call.
	id, _ := answer.Content["id"].(string)
	target := req.Params.RequestState
	valid := false
	for _, a := range t.args {
		valid = valid || a.name == target && a.kind == "string" && len(a.enum) == 0
	}
	if answer.Action != "accept" || !valid || !uuidSpec.MatchString(id) {
		return raw, true
	}
	in := map[string]any{}
	if len(raw) > 0 && json.Unmarshal(raw, &in) != nil {
		return raw, true
	}
	if in == nil {
		// "arguments": null decodes to a nil map.
		in = map[string]any{}
	}
	in[target] = id
	out, err := json.Marshal(in)
	if err != nil {
		return raw, true
	}
	return out, true
}
