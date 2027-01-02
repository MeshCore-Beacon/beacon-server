// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"errors"
	"fmt"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
)

// Error codes a tool can fail with.
const (
	codeInvalidArgument  = "INVALID_ARGUMENT"
	codeNotFound         = "NOT_FOUND"
	codeDeadlineExceeded = "DEADLINE_EXCEEDED"
	codeTooLarge         = "RESPONSE_TOO_LARGE"
	codeExhausted        = "RESOURCE_EXHAUSTED"
	codeUnavailable      = "UNAVAILABLE"
	codeInternal         = "INTERNAL"
)

const (
	cannotAnswer = "The server could not answer this request."
	unreadable   = "The server returned data that could not be read."
	tooSlow      = "This took too long. Retry, or ask for less in one call."
	tooLarge     = "The result is too large to return."
	busy         = "Too many requests are running. Retry in a moment."
)

// callError is a failure the model should see and can act on.
type callError struct {
	Code       string `json:"code"`
	Message    string `json:"message"`
	RetryAfter int    `json:"retryAfterSeconds,omitempty"`
	// TryInstead are arguments that turn the same call into its first part. The others stay as they were.
	TryInstead map[string]string `json:"tryInstead,omitempty"`
	// Quality is what the answer would have warned of and the smaller calls cannot know.
	Quality map[string]any `json:"quality,omitempty"`
}

func (e *callError) Error() string { return e.Code + ": " + e.Message }

func errInvalid(format string, a ...any) error {
	return &callError{Code: codeInvalidArgument, Message: fmt.Sprintf(format, a...)}
}

func errInternal(message string) error { return &callError{Code: codeInternal, Message: message} }

// verdict ends a tool early with an answer that is no failure: not_found or ambiguous.
type verdict struct{ envelope }

func (v *verdict) Error() string { return v.Status + ": " + v.Summary }

// protocolError renders a failure for the methods that, unlike tools, have no result to carry it.
func protocolError(err error) error {
	var ce *callError
	if !errors.As(err, &ce) {
		return err
	}
	code := int64(jsonrpc.CodeInternalError)
	switch ce.Code {
	case codeInvalidArgument:
		code = jsonrpc.CodeInvalidParams
	case codeExhausted:
		code = jsonrpc.CodeInvalidRequest
	}
	return &jsonrpc.Error{Code: code, Message: ce.Error()}
}
