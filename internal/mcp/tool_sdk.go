// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/MeshCore-Beacon/beacon-server/internal/metrics"
)

// tool holds discovery metadata and one generic SDK registration closure.
// There is no second untyped tool handler or hand-written input schema.
type tool struct {
	name     string
	title    string
	desc     string
	schema   *jsonschema.Schema
	err      error
	register func(*service, *sdk.Tool)
}

func (t *tool) hasArg(name string) bool {
	if t.schema == nil {
		return false
	}
	_, ok := t.schema.Properties[name]
	return ok
}

// Only constraints not expressible in a Go field type are applied here.
// Property names, types, descriptions and required fields are SDK-inferred.
type schemaConstraint struct {
	name     string
	enum     []string
	min, max *float64
}

func enumConstraint(name string, values []string) schemaConstraint {
	return schemaConstraint{name: name, enum: values}
}

func intConstraint(name string, min, max int) schemaConstraint {
	return schemaConstraint{name: name, min: ptr(float64(min)), max: ptr(float64(max))}
}

// normalizeInput trims every string argument and rejects a required string
// that is blank after trimming. The SDK has already checked types and bounds.
func normalizeInput(t *tool, input any) error {
	v := reflect.ValueOf(input).Elem()
	for i := range v.NumField() {
		f := v.Field(i)
		if f.Kind() != reflect.String {
			continue
		}
		f.SetString(strings.TrimSpace(f.String()))
		name, _, _ := strings.Cut(v.Type().Field(i).Tag.Get("json"), ",")
		if f.String() == "" && slices.Contains(t.schema.Required, name) {
			return errInvalid("%s must not be empty.", name)
		}
	}
	return nil
}

func newTool[In any](name, title, description string, run func(context.Context, *service, In) (*envelope, error), constraints ...schemaConstraint) *tool {
	t := &tool{name: name, title: title, desc: description}
	// The dynamic REST operation is intentionally a free-form JSON object.
	// Keep its raw JSON until REST parameter validation so integers stay exact.
	schema, err := jsonschema.ForType(reflect.TypeFor[In]().Elem(), &jsonschema.ForOptions{
		TypeSchemas: map[reflect.Type]*jsonschema.Schema{
			reflect.TypeFor[json.RawMessage](): {Type: "object", MaxProperties: ptr(40)},
		},
	})
	if err != nil {
		t.err = err
		return t
	}
	t.schema = schema
	for name, property := range schema.Properties {
		// Pointers model omission, not explicit null.
		if len(property.Types) == 2 && property.Types[0] == "null" {
			property.Type, property.Types = property.Types[1], nil
		}
		if property.Type == "string" {
			max := 256
			if name == "cursor" {
				max = maxCursorLen
			}
			property.MaxLength = &max
		}
		switch name {
		case "iata":
			property.Extra = map[string]any{"x-mcp-header": "Iata"}
		case "region":
			property.Extra = map[string]any{"x-mcp-header": "Region"}
		case "operation":
			property.Extra = map[string]any{"x-mcp-header": "Operation"}
		}
	}
	for _, name := range schema.Required {
		if p := schema.Properties[name]; p != nil && p.Type == "string" {
			p.MinLength = ptr(1)
		}
	}
	for _, constraint := range constraints {
		property := schema.Properties[constraint.name]
		if property == nil {
			t.err = fmt.Errorf("constraint references unknown input %s", constraint.name)
			return t
		}
		if len(constraint.enum) != 0 {
			property.Enum = make([]any, len(constraint.enum))
			for i, value := range constraint.enum {
				property.Enum[i] = value
			}
			property.MaxLength = nil
		}
		property.Minimum, property.Maximum = constraint.min, constraint.max
	}
	t.register = func(s *service, definition *sdk.Tool) {
		sdk.AddTool(s.server, definition, func(ctx context.Context, req *sdk.CallToolRequest, input In) (*sdk.CallToolResult, any, error) {
			res := callTypedTool(ctx, s, t, req, input, run)
			if len(res.InputRequests) != 0 {
				return res, nil, nil
			}
			body, ok := res.StructuredContent.(json.RawMessage)
			if !ok {
				return toResult(&envelope{Status: "error", Error: &callError{Code: codeInternal, Message: "The server returned an invalid result."}}), nil, nil
			}
			if err := checkResultContract(t.name, body); err != nil {
				slog.ErrorContext(ctx, "mcp: tool result broke its status contract", "component", "mcp", "tool", t.name, "rule", err.Error())
				return toResult(&envelope{Status: "error", Error: &callError{Code: codeInternal, Message: "The server returned an invalid result."}}), nil, nil
			}
			if res.IsError {
				return res, nil, nil
			}
			// Retain the bounded JSON and any resource link. The SDK validates
			// the output and creates the normal text fallback.
			res.StructuredContent = nil
			if len(res.Content) == 1 {
				res.Content = nil
			}
			return res, body, nil
		})
	}
	return t
}

func callTypedTool[In any](ctx context.Context, s *service, t *tool, req *sdk.CallToolRequest, input In, run func(context.Context, *service, In) (*envelope, error)) *sdk.CallToolResult {
	if s.cfg.Progress {
		ctx = withToolProgress(ctx, req)
	}
	c := caller{name: "public"}
	if req.Extra != nil {
		c = callerFrom(req.Extra.Header)
	}
	ctx, cancel := withBudget(ctx, c)
	defer cancel()
	if err := normalizeInput(t, input); err != nil {
		return toolError(t, err)
	}
	var err error
	var original, effective wireArgs
	var env *envelope
	var continuation continuation
	// Only tools using receipt/cursor state or cross-cutting list options
	// need the canonical JSON representation. Ordinary typed calls bypass it.
	needsWire := t.hasArg("cursor") || t.hasArg("fields") || t.hasArg("summaryOnly") || t.hasArg("scope") || t.hasArg("onAmbiguous") || req.Params.RequestState != "" || len(req.Params.InputResponses) != 0
	if needsWire {
		original, err = canonicalInput(input)
		if err != nil {
			return toolError(t, err)
		}
		effective = maps.Clone(original)
		env, err = s.applyChoice(t, req, effective)
		if err != nil {
			return toolError(t, err)
		}
		if env != nil {
			return toResult(env)
		}
		if _, err := projectionFields(effective.str("fields"), effective.boolean("summaryOnly")); err != nil {
			return toolError(t, err)
		}
		continuation, err = prepareContinuation(t, effective, time.Now(), original)
		if err != nil {
			return toolError(t, err)
		}
	}
	// Only a pinned continuation or a signed choice requires changing the
	// SDK-decoded input. Ordinary handlers receive that typed input directly.
	if !maps.EqualFunc(original, effective, func(a, b json.RawMessage) bool { return bytes.Equal(a, b) }) {
		body, err := json.Marshal(effective)
		if err != nil {
			return toolError(t, err)
		}
		if err := json.Unmarshal(body, &input); err != nil {
			return toolError(t, err)
		}
	}
	leave, ok := s.gate.enter(c.client)
	if !ok {
		return toolError(t, &callError{Code: codeExhausted, Message: "Too many requests are running. Retry in a moment.", RetryAfter: 2})
	}
	defer leave()
	ctx = context.WithValue(ctx, continuationKey{}, &continuation)
	diagnostics := &shapeDiagnostics{}
	ctx = context.WithValue(ctx, shapeDiagnosticsKey{}, diagnostics)
	env, err = run(ctx, s, input)
	if err != nil {
		if ctx.Err() == context.DeadlineExceeded {
			err = &callError{Code: codeDeadlineExceeded, Message: "This took too long. Ask for a shorter time range or a smaller area."}
		}
		return toolError(t, err)
	}
	if env == nil {
		return toolError(t, &callError{Code: codeInternal, Message: "The server returned no tool result."})
	}
	env.Notes = (shaped{userText: diagnostics.userText.Load(), textModified: diagnostics.modified.Load()}).appendNotes(env.Notes)
	if env.Status == "" {
		env.Status = "ok"
	}
	if t.name != "beacon_call_operation" {
		env.Data = normalizeToolTimes("", env.Data)
		normalizeToolTimes("", env.Candidates)
		normalizeToolTimes("", env.Scope)
	}
	if env.Status == "ok" {
		if scope := effective.str("scope"); scope != "" && effective.str("cursor") == "" && !effective.has("afterObservationId") && !effective.has("afterId") {
			s.suggestScope(ctx, env, scope)
		}
		if err := projectRows(env, effective.str("fields"), effective.boolean("summaryOnly")); err != nil {
			return toolError(t, err)
		}
	}
	if err := continuation.finish(env); err != nil {
		return toolError(t, err)
	}
	if ask := s.askWhich(t, env, req, original, effective); ask != nil {
		return ask
	}
	return toResult(env)
}

// schemaErrorPath keeps only the JSON pointer and failed keyword of an SDK
// output validation error, such as "/properties/data: required". The rest of
// the message can quote upstream values, which must not reach the logs.
func schemaErrorPath(err error) string {
	msg := err.Error()
	i := strings.LastIndex(msg, "validating /")
	if i < 0 {
		return "unknown"
	}
	path := msg[i+len("validating "):]
	if j := strings.Index(path, ": "); j >= 0 {
		keyword := path[j+2:]
		if k := strings.IndexAny(keyword, ": "); k >= 0 {
			keyword = keyword[:k]
		}
		path = path[:j] + ": " + keyword
	}
	return path
}

func toolError(t *tool, err error) *sdk.CallToolResult {
	var ce *callError
	if !errors.As(err, &ce) {
		ce = &callError{Code: codeInternal, Message: "The server could not answer this request."}
		if errors.Is(err, context.DeadlineExceeded) {
			ce = &callError{Code: codeDeadlineExceeded, Message: "This took too long. Ask for a shorter time range or a smaller area."}
		}
		slog.Error("mcp: tool failed", "component", "mcp", "tool", t.name, "error", err)
	}
	if ce.Code == codeNotFound {
		return toResult(&envelope{Status: "not_found", Summary: ce.Message, Reason: ce.Reason})
	}
	return toResult(&envelope{Status: "error", Error: ce})
}

// toolCallMiddleware translates SDK validation failures to Beacon's existing
// public envelope and records the actual result after SDK validation.
func (s *service) toolCallMiddleware(ctx context.Context, method string, req sdk.Request, next sdk.MethodHandler) (sdk.Result, error) {
	start := time.Now()
	res, err := next(ctx, method, req)
	call, ok := req.(*sdk.CallToolRequest)
	if !ok || call.Params == nil {
		return res, err
	}
	if err != nil {
		var protocolErr *jsonrpc.Error
		if errors.As(err, &protocolErr) {
			return res, err
		}
		// SDK output validation errors can include arbitrary upstream values.
		// Do not return or log these values.
		slog.ErrorContext(ctx, "mcp: SDK tool result validation failed", "component", "mcp", "tool", call.Params.Name, "path", schemaErrorPath(err))
		res = toResult(&envelope{Status: "error", Error: &callError{Code: codeInternal, Message: "The server returned a result that did not match its advertised schema."}})
		err = nil
	}
	result, ok := res.(*sdk.CallToolResult)
	if !ok || result == nil {
		return res, err
	}
	if !result.IsError && len(result.InputRequests) == 0 {
		if body, ok := result.StructuredContent.(json.RawMessage); ok && len(body) > resultMaxBytes {
			result = toResult(&envelope{Status: "error", Error: &callError{Code: codeTooLarge, Message: "The result is too large to return. Lower the limit or narrow the filters."}})
		}
	}
	if result.IsError && result.StructuredContent == nil {
		// SDK rejects invalid arguments before calling the typed handler.
		// Do not echo arbitrary input values from its validation diagnostics.
		result = toResult(&envelope{Status: "error", Error: &callError{Code: codeInvalidArgument, Message: "Arguments do not match the advertised tool schema. Check the argument names, types and bounds."}})
	}
	outcome := "asked"
	if len(result.InputRequests) == 0 {
		outcome = codeInternal
		if body, ok := result.StructuredContent.(json.RawMessage); ok {
			var env struct {
				Status string     `json:"status"`
				Error  *callError `json:"error"`
			}
			if json.Unmarshal(body, &env) == nil {
				outcome = env.Status
				if env.Error != nil {
					outcome = env.Error.Code
				}
			}
		}
	}
	c := caller{name: "public"}
	if req.GetExtra() != nil {
		c = callerFrom(req.GetExtra().Header)
	}
	elapsed := time.Since(start)
	metrics.MCPToolCalls.WithLabelValues(call.Params.Name, outcome).Inc()
	metrics.MCPToolDuration.WithLabelValues(call.Params.Name).Observe(elapsed.Seconds())
	slog.InfoContext(ctx, "mcp: tool call", "component", "mcp", "tool", call.Params.Name, "caller", c.name, "outcome", outcome,
		"trace_id", traceFrom(ctx).id(), "duration_ms", float64(elapsed)/float64(time.Millisecond))
	return result, err
}
