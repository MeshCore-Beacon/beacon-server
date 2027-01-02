// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"context"
	"errors"
	"log/slog"
	"strings"

	"github.com/google/jsonschema-go/jsonschema"
	sdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

// toolsets are the tools by subject. Each adds its own; a tool is an input struct and a method that answers it.
var toolsets = []func(*service){
	(*service).addServerTools,
	(*service).addStatsTools,
	(*service).addNodeTools,
	(*service).addObserverTools,
	(*service).addPacketTools,
	(*service).addRouteTools,
	(*service).addCompareTool,
}

// envelopeSchema is the output schema the tools share. It is kept small because clients send every
// tool definition with each model request; the fields are described once, in the server instructions.
var envelopeSchema = &jsonschema.Schema{
	Type:       "object",
	Properties: map[string]*jsonschema.Schema{"status": {Type: "string", Enum: []any{"ok", "not_found", "ambiguous", "error"}}},
	Required:   []string{"status"},
}

// envelopeOf is the shared output schema with the data spelled out.
func envelopeOf[Data any]() *jsonschema.Schema {
	out := envelopeSchema.CloneSchemas()
	out.Properties["data"] = schemaOf[Data]()
	return out
}

// addTool adds a read-only tool. The SDK checks the arguments against the schema of In, decodes them, and
// renders the envelope as structured content and as the same JSON in text.
func addTool[In any](s *service, name, title, desc string, run func(context.Context, In) (*envelope, error)) {
	addToolReturning(s, name, title, desc, envelopeSchema, run)
}

func addToolReturning[In any](s *service, name, title, desc string, output *jsonschema.Schema, run func(context.Context, In) (*envelope, error)) {
	def := &sdk.Tool{
		Name: name, Title: title, Description: desc, InputSchema: inputSchema[In](), OutputSchema: output,
		Annotations: &sdk.ToolAnnotations{ReadOnlyHint: true, IdempotentHint: true, OpenWorldHint: new(false)},
	}
	s.tools = append(s.tools, def)
	sdk.AddTool(s.server, def, func(ctx context.Context, _ *sdk.CallToolRequest, in In) (*sdk.CallToolResult, *envelope, error) {
		env, err := run(ctx, in)
		env, err = settle(ctx, name, env, err)
		// Only here is it known what would make this call smaller, and only once the SDK has written the answer is
		// its size. So the error is made now, for limitSize to use if it has to.
		smaller := errTooLarge(in, env)
		budgetFrom(ctx).tooLarge = smaller
		var ce *callError
		if errors.As(err, &ce) && ce.Code == codeTooLarge { // one of the reads was
			err = smaller
		}
		return nil, env, err
	})
}

// errTooLarge is the failure of an answer that is too large, with a smaller call to make instead.
func errTooLarge(in any, env *envelope) *callError {
	if env != nil {
		if smaller := env.inParts.instead(); smaller != nil {
			return smaller
		}
	}
	return &callError{Code: codeTooLarge, Message: tooLarge + askForLess(in)}
}

// askForLess suggests what would make this very call's answer smaller. Only its input knows: an argument that one
// use of a tool takes, another refuses.
func askForLess(in any) string {
	var ways []string
	if in, ok := in.(interface{ smaller() string }); ok && in.smaller() != "" {
		ways = append(ways, in.smaller())
	}
	if in, ok := in.(interface{ bulky() bool }); ok && in.bulky() {
		ways = append(ways, "detail=concise")
	}
	if len(ways) == 0 {
		return " Ask about something narrower."
	}
	return " Use " + strings.Join(ways, ", or ") + "."
}

// settle decides how a tool ended: an envelope, or a callError. "Not found" is an answer, so the model can
// read it; anything unexpected is logged and told apart from bad arguments.
func settle(ctx context.Context, name string, env *envelope, err error) (*envelope, error) {
	var ce *callError
	var v *verdict
	switch {
	case err == nil:
		if env.Status == "" {
			env.Status = "ok"
		}
		return env, nil
	case errors.As(err, &v):
		return &v.envelope, nil
	case ctx.Err() == context.DeadlineExceeded:
		return nil, &callError{Code: codeDeadlineExceeded, Message: tooSlow}
	case !errors.As(err, &ce):
		slog.Error("mcp: tool failed", "component", "mcp", "tool", name, "error", err)
		return nil, errInternal(cannotAnswer)
	case ce.Code == codeNotFound:
		return &envelope{Status: "not_found", Summary: ce.Message}, nil
	}
	return nil, ce
}
