// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"

	"github.com/go-chi/chi/v5"

	"github.com/MeshCore-Beacon/beacon-server/internal/metrics"
)

// get runs one public REST read in-process and returns its JSON body. The path is relative to
// /api/v1 and comes only from this package's own code, never from a caller.
func (s *service) get(ctx context.Context, path string, query url.Values) (json.RawMessage, error) {
	b := budgetFrom(ctx)
	if b.reads == 0 {
		return nil, &callError{Code: codeExhausted, Message: "This request needed too many lookups. Ask for less in one call."}
	}
	b.reads--
	// Every read is charged, not only the HTTP request: one request can carry several calls.
	if wait, ok := s.rate.take(b.caller.client, s.rpmFor(b.caller)); !ok {
		return nil, &callError{Code: codeExhausted, Message: "Request rate limit exceeded. Retry later.", RetryAfter: wait}
	}
	target := "/api/v1" + path
	if enc := query.Encode(); enc != "" {
		target += "?" + enc
	}
	// A fresh route context: the outer /mcp match must not leak into this router's matching.
	rctx := context.WithValue(ctx, chi.RouteCtxKey, chi.NewRouteContext())
	req, err := http.NewRequestWithContext(rctx, http.MethodGet, target, nil)
	if err != nil {
		return nil, errInvalid("The request could not be built from these arguments.")
	}
	req.RemoteAddr = b.caller.addr
	rec := &boundedRecorder{header: http.Header{}, limit: readMaxBytes}
	s.reads.ServeHTTP(rec, req)
	metrics.MCPReads.WithLabelValues(strconv.Itoa(rec.statusOr200() / 100 * 100)).Inc()
	return decodeRead(ctx, rec)
}

// read makes one REST read and decodes it.
func (s *service) read(ctx context.Context, path string, query url.Values, into any) error {
	raw, err := s.get(ctx, path, query)
	if err != nil {
		return err
	}
	return decode(raw, into)
}

func decode(raw json.RawMessage, into any) error {
	if json.Unmarshal(raw, into) != nil {
		return errInternal(unreadable)
	}
	return nil
}

// registry reads one of the area lists, once per call however often it is needed.
func (s *service) registry(ctx context.Context, path string, into any) error {
	b := budgetFrom(ctx)
	if b.registry[path] == nil {
		raw, err := s.get(ctx, path, nil)
		if err != nil {
			return err
		}
		b.registry[path] = raw
	}
	return decode(b.registry[path], into)
}

var epochDemand = regexp.MustCompile(`must be epoch milliseconds between 0 and \d+, with`)

func decodeRead(ctx context.Context, rec *boundedRecorder) (json.RawMessage, error) {
	status := rec.statusOr200()
	if rec.overflow {
		return nil, &callError{Code: codeTooLarge, Message: tooLarge}
	}
	if status >= 200 && status < 300 {
		return json.RawMessage(bytes.TrimSpace(rec.body.Bytes())), nil
	}
	var upstream struct {
		Error struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	_ = json.Unmarshal(rec.body.Bytes(), &upstream)
	retry, _ := strconv.Atoi(rec.header.Get("Retry-After"))
	// Tools take ages and dates, so a client cannot act on a demand for epoch times.
	msg := epochDemand.ReplaceAllString(strings.TrimSpace(upstream.Error.Message), "need")
	switch {
	case status == http.StatusNotFound:
		return nil, &callError{Code: codeNotFound, Message: cmp.Or(msg, "Nothing matches that identifier.")}
	case status == http.StatusBadRequest || status == http.StatusUnprocessableEntity:
		return nil, &callError{Code: codeInvalidArgument, Message: cmp.Or(msg, "The server rejected these arguments.")}
	case status == http.StatusTooManyRequests:
		return nil, &callError{Code: codeExhausted, Message: "Request rate limit exceeded. Retry later.", RetryAfter: retry}
	case status == http.StatusServiceUnavailable && (upstream.Error.Code == "deadline_exceeded" || ctx.Err() != nil):
		return nil, &callError{Code: codeDeadlineExceeded, Message: cmp.Or(msg, tooSlow), RetryAfter: retry}
	case status == http.StatusServiceUnavailable:
		return nil, &callError{Code: codeUnavailable, Message: cmp.Or(msg, "This data is not available right now. Retry later."), RetryAfter: retry}
	}
	// Other failures can carry internals; say nothing specific.
	return nil, errInternal(cannotAnswer)
}

// boundedRecorder holds a handler's response up to limit bytes and drops the rest.
type boundedRecorder struct {
	header   http.Header
	body     bytes.Buffer
	status   int
	limit    int
	overflow bool
}

func (r *boundedRecorder) Header() http.Header { return r.header }

func (r *boundedRecorder) WriteHeader(status int) {
	if r.status == 0 {
		r.status = status
	}
}

func (r *boundedRecorder) Write(p []byte) (int, error) {
	if r.status == 0 {
		r.status = http.StatusOK
	}
	if room := r.limit - r.body.Len(); len(p) > room {
		r.overflow = true
		if room > 0 {
			r.body.Write(p[:room])
		}
		return len(p), nil
	}
	return r.body.Write(p)
}

func (r *boundedRecorder) statusOr200() int {
	if r.status == 0 {
		return http.StatusOK
	}
	return r.status
}
