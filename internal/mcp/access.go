// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/go-chi/httprate"
	"github.com/modelcontextprotocol/go-sdk/auth"
	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/MeshCore-Beacon/beacon-server/internal/metrics"
)

// headerAddr carries the client address to the handlers. The access layer sets it on every request it lets
// through, over whatever the client sent, so it can be trusted.
const headerAddr = "X-Beacon-Mcp-Addr"

const maxBody = 256 << 10 // largest request body

// caller is who is behind one MCP request.
type caller struct {
	name   string // key name, or "public"
	client string // what the limits count by: "key:<name>" or "ip:<addr>"
	addr   string // for the guards
}

func callerFrom(extra *sdk.RequestExtra) caller {
	if extra == nil {
		return caller{name: "public", client: "ip:"}
	}
	return newCaller(extra.TokenInfo, extra.Header.Get(headerAddr))
}

func newCaller(token *auth.TokenInfo, addr string) caller {
	if token != nil {
		return caller{name: token.UserID, client: "key:" + token.UserID, addr: addr}
	}
	ip, _, err := net.SplitHostPort(addr)
	if err != nil {
		ip = addr
	}
	return caller{name: "public", client: "ip:" + httprate.CanonicalizeIP(ip), addr: addr}
}

// access checks origin, key and request rate before a request reaches the MCP handler.
func (s *service) access(next http.Handler) http.Handler {
	admitted := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c := newCaller(auth.TokenInfoFromContext(r.Context()), r.RemoteAddr)
		charge := func() bool {
			wait, ok := s.rate.take(c.client, s.rpmFor(c))
			if !ok {
				metrics.MCPRejected.WithLabelValues("rate").Inc()
				w.Header().Set("Retry-After", strconv.Itoa(wait))
				httpError(w, http.StatusTooManyRequests, "rate_limited", "Request rate limit exceeded. Retry later.")
			}
			return ok
		}
		if !charge() {
			return
		}
		more, ok := batched(r)
		if !ok {
			httpError(w, http.StatusBadRequest, "invalid_request", "The batch is not valid JSON.")
			return
		}
		for range more {
			if !charge() {
				return
			}
		}
		r.Header.Set(headerAddr, c.addr)
		// The key has done its job; keep it away from handlers and logs.
		r.Header.Del("Authorization")
		next.ServeHTTP(&deadlineWriter{ResponseWriter: w, rc: http.NewResponseController(w)}, r)
	})
	return s.sameOrigin(s.requireKey(admitted))
}

// batched counts the JSON-RPC messages in r after the first. Protocol versions before 2025-06-18 let one request
// carry many, and a small batch of list requests has a very large answer. The SDK's parser is laxer than this one,
// so a batch that cannot be counted is not ok.
func batched(r *http.Request) (more int, ok bool) {
	head, _ := io.ReadAll(io.LimitReader(r.Body, maxBody+1))
	r.Body = struct {
		io.Reader
		io.Closer
	}{io.MultiReader(bytes.NewReader(head), r.Body), r.Body}
	if len(head) > maxBody || !bytes.HasPrefix(bytes.TrimSpace(head), []byte("[")) {
		return 0, true // the SDK refuses the first kind by its size
	}
	var batch []json.RawMessage
	// Like the SDK, read the first value and ignore what follows it.
	if json.NewDecoder(bytes.NewReader(head)).Decode(&batch) != nil {
		return 0, false
	}
	return max(len(batch)-1, 0), true
}

// requireKey lets only configured keys through, when there are any.
func (s *service) requireKey(next http.Handler) http.Handler {
	if len(s.cfg.Keys) == 0 {
		return next
	}
	const challenge = `Bearer realm="beacon-mcp"`
	sums := make(map[string][sha256.Size]byte, len(s.cfg.Keys))
	for _, k := range s.cfg.Keys {
		sums[k.Name] = sha256.Sum256([]byte(k.Key))
	}
	// Digests are compared in constant time, so neither a key's content nor its length leaks.
	verify := func(_ context.Context, token string, _ *http.Request) (*auth.TokenInfo, error) {
		sum := sha256.Sum256([]byte(token))
		var hit *auth.TokenInfo
		for name, want := range sums {
			if subtle.ConstantTimeCompare(sum[:], want[:]) == 1 {
				hit = &auth.TokenInfo{UserID: name}
			}
		}
		if hit == nil {
			return nil, auth.ErrInvalidToken
		}
		return hit, nil
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// The SDK names no scheme when the key is missing; a 401 has to.
		w.Header().Set("WWW-Authenticate", challenge)
		ok := false
		auth.RequireBearerToken(verify, &auth.RequireBearerTokenOptions{AllowMissingExpiration: true})(
			http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				ok = true
				w.Header().Del("WWW-Authenticate")
				next.ServeHTTP(w, r)
			})).ServeHTTP(w, r)
		if !ok {
			metrics.MCPRejected.WithLabelValues("key").Inc()
		}
	})
}

// sameOrigin stops other sites' pages driving the endpoint from a browser. Requests that are not from a
// browser, same-host ones, the web app's and the configured extras pass.
func (s *service) sameOrigin(next http.Handler) http.Handler {
	guard := http.NewCrossOriginProtection()
	trusted := s.cfg.AllowedOrigins
	if u, err := url.Parse(strings.ToLower(s.webURL)); err == nil && u.Host != "" {
		trusted = append([]string{u.Scheme + "://" + u.Host}, trusted...)
	}
	for _, origin := range trusted {
		if err := guard.AddTrustedOrigin(origin); err != nil {
			slog.Error("mcp: ignoring an origin", "component", "mcp", "origin", origin, "error", err)
		}
	}
	guard.SetDenyHandler(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		metrics.MCPRejected.WithLabelValues("origin").Inc()
		httpError(w, http.StatusForbidden, "forbidden_origin", "This origin may not call the MCP endpoint.")
	}))
	return guard.Handler(next)
}

func httpError(w http.ResponseWriter, status int, code, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write([]byte(`{"error":{"code":"` + code + `","message":"` + message + `"}}`))
}

// writeStall is how long one write to a client may block. The HTTP server has no write timeout, so
// without this a client that stops reading a stream would hold its writer, and the notices queued
// behind it, for as long as the connection lasts.
const writeStall = 30 * time.Second

// deadlineWriter renews the connection's write deadline before every write.
type deadlineWriter struct {
	http.ResponseWriter
	rc *http.ResponseController
}

func (w *deadlineWriter) Write(p []byte) (int, error) {
	_ = w.rc.SetWriteDeadline(time.Now().Add(writeStall))
	return w.ResponseWriter.Write(p)
}

func (w *deadlineWriter) Flush() {
	_ = w.rc.SetWriteDeadline(time.Now().Add(writeStall))
	_ = w.rc.Flush()
}

func (w *deadlineWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }
