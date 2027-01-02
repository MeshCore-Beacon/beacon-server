// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"slices"
	"time"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/MeshCore-Beacon/beacon-server/internal/metrics"
)

const callTool = "tools/call"

// middleware is what every request passes on its way to a handler, outermost first.
func (s *service) middleware() []sdk.Middleware {
	return []sdk.Middleware{containPanics, s.observeTools, renderErrors, s.streams.limit, s.limitWork, limitSize, s.normalizeArguments}
}

// containPanics stops a panic from ending the process: the SDK runs handlers on its own goroutines, outside the
// HTTP router's recovery.
func containPanics(next sdk.MethodHandler) sdk.MethodHandler {
	return func(ctx context.Context, method string, req sdk.Request) (res sdk.Result, err error) {
		defer func() {
			if p := recover(); p != nil {
				slog.Error("mcp: handler panicked", "component", "mcp", "method", method, "panic", fmt.Sprint(p), "stack", string(debug.Stack()))
				res, err = nil, &jsonrpc.Error{Code: jsonrpc.CodeInternalError, Message: codeInternal + ": " + cannotAnswer}
			}
		}()
		return next(ctx, method, req)
	}
}

// observeTools counts and logs each tool call by how it ended.
func (s *service) observeTools(next sdk.MethodHandler) sdk.MethodHandler {
	return func(ctx context.Context, method string, req sdk.Request) (sdk.Result, error) {
		start := time.Now()
		out, err := next(ctx, method, req)
		call, isCall := req.(*sdk.CallToolRequest)
		res, ok := out.(*sdk.CallToolResult)
		if err != nil || !isCall || !ok {
			return out, err
		}
		var end struct {
			Status string `json:"status"`
		}
		if raw, ok := res.StructuredContent.(json.RawMessage); ok {
			_ = json.Unmarshal(raw, &end)
		}
		outcome := end.Status
		var ce *callError
		if errors.As(res.GetError(), &ce) {
			outcome = ce.Code
		}
		name, elapsed := call.Params.Name, time.Since(start)
		if s.tool(name) == nil {
			name = "unknown" // the name came from the client; keep it out of the metric labels
		}
		metrics.MCPToolCalls.WithLabelValues(name, outcome).Inc()
		metrics.MCPToolDuration.WithLabelValues(name).Observe(elapsed.Seconds())
		slog.Info("mcp: tool call", "component", "mcp", "tool", name, "caller", callerFrom(call.Extra).name, "outcome", outcome,
			"duration_ms", float64(elapsed)/float64(time.Millisecond))
		return out, nil
	}
}

func (s *service) tool(name string) *sdk.Tool {
	if i := slices.IndexFunc(s.tools, func(t *sdk.Tool) bool { return t.Name == name }); i >= 0 {
		return s.tools[i]
	}
	return nil
}

// renderErrors gives failures the form each method reports them in. A tool's comes back as a result with isError
// and a code, whoever found it: the tool, a limit, or the SDK. The SDK tells the last two kinds apart by where it
// puts the error: arguments it refuses are an error result, an answer it cannot send is a Go error.
func renderErrors(next sdk.MethodHandler) sdk.MethodHandler {
	return func(ctx context.Context, method string, req sdk.Request) (sdk.Result, error) {
		out, err := next(ctx, method, req)
		if method != callTool {
			return out, protocolError(err)
		}
		var ce *callError
		var wire *jsonrpc.Error
		switch res, _ := out.(*sdk.CallToolResult); {
		case errors.As(err, &wire): // no such tool
			return nil, err
		case err == nil && (res == nil || res.GetError() == nil):
			return out, nil
		case errors.As(err, &ce) || err == nil && errors.As(res.GetError(), &ce):
			return failed(ce), nil
		case err == nil:
			return failed(&callError{Code: codeInvalidArgument, Message: cleanString(res.GetError().Error(), 400)}), nil
		}
		slog.Error("mcp: answer could not be sent", "component", "mcp", "error", err)
		return failed(&callError{Code: codeInternal, Message: cannotAnswer}), nil
	}
}

// failed renders a failure in the shape every tool answers in.
func failed(ce *callError) *sdk.CallToolResult {
	body, _ := json.Marshal(&envelope{Status: "error", Error: ce})
	res := &sdk.CallToolResult{Content: []sdk.Content{&sdk.TextContent{Text: string(body)}}, StructuredContent: json.RawMessage(body)}
	res.SetError(ce)
	return res
}

// limitWork gives everything that reads data a slot among the running calls, a deadline and a budget of reads.
func (s *service) limitWork(next sdk.MethodHandler) sdk.MethodHandler {
	return func(ctx context.Context, method string, req sdk.Request) (sdk.Result, error) {
		switch method {
		case callTool, "resources/read", "prompts/get", "completion/complete":
		default:
			return next(ctx, method, req)
		}
		c := callerFrom(req.GetExtra())
		leave, ok := s.gate.enter(c.client)
		if !ok {
			return nil, &callError{Code: codeExhausted, Message: busy, RetryAfter: 2}
		}
		defer leave()
		ctx, cancel := withBudget(ctx, c)
		defer cancel()
		return next(ctx, method, req)
	}
}

// limitSize refuses a tool's answer that is too large. It looks at the JSON the SDK wrote, so nothing is written
// twice to be measured. The reads behind an answer are bounded already.
func limitSize(next sdk.MethodHandler) sdk.MethodHandler {
	return func(ctx context.Context, method string, req sdk.Request) (sdk.Result, error) {
		out, err := next(ctx, method, req)
		if res, ok := out.(*sdk.CallToolResult); ok && err == nil {
			if raw, ok := res.StructuredContent.(json.RawMessage); ok && len(raw) > resultMaxBytes {
				return nil, budgetFrom(ctx).tooLarge
			}
		}
		return out, err
	}
}

// maxArguments bounds a call's arguments as a whole. A limit on each string would say the same in every tool
// definition, which clients send along with each model request.
const maxArguments = 16 << 10

// normalizeArguments evens out a tool call's arguments before the SDK validates them.
func (s *service) normalizeArguments(next sdk.MethodHandler) sdk.MethodHandler {
	return func(ctx context.Context, method string, req sdk.Request) (sdk.Result, error) {
		call, ok := req.(*sdk.CallToolRequest)
		if !ok {
			return next(ctx, method, req)
		}
		if len(call.Params.Arguments) > maxArguments {
			return nil, errInvalid("The arguments are too long.")
		}
		if tool := s.tool(call.Params.Name); tool != nil {
			// Anything that is not an object goes on as it is, for the SDK to refuse.
			var in map[string]json.RawMessage
			if json.Unmarshal(call.Params.Arguments, &in) == nil && in != nil {
				normalize(in, tool.InputSchema.(*jsonschema.Schema))
				if raw, err := json.Marshal(in); err == nil {
					call.Params.Arguments = raw
				}
			}
		}
		return next(ctx, method, req)
	}
}
