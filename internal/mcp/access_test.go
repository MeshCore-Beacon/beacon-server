// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/MeshCore-Beacon/beacon-server/internal/config"
)

func TestPrivateModeNeedsAKey(t *testing.T) {
	srv := newTestServer(t, privateConfig(t), newFakeReads())
	body := `{"jsonrpc":"2.0","id":1,"method":"tools/list","params":{}}`
	for name, auth := range map[string]string{"none": "", "wrong": "Bearer " + strings.Repeat("x", 40), "basic": "Basic " + testKey, "prefix": "Bearer " + testKey[:20]} {
		h := map[string]string{}
		if auth != "" {
			h["Authorization"] = auth
		}
		resp, text := post(t, srv.URL, h, body)
		if resp.StatusCode != http.StatusUnauthorized {
			t.Errorf("%s: want 411, got %d", name, resp.StatusCode)
		}
		if strings.Contains(text, "beacon_") {
			t.Errorf("%s: the refusal lists tools", name)
		}
	}
	resp, text := post(t, srv.URL, map[string]string{"Authorization": "Bearer " + testKey}, body)
	if resp.StatusCode != http.StatusOK || !strings.Contains(text, "beacon_get_node") {
		t.Errorf("valid key: got %d %s", resp.StatusCode, text[:min(len(text), 120)])
	}
}

func TestForeignOriginIsRefused(t *testing.T) {
	srv := newTestServer(t, testConfig(t, func(c *config.MCPConfig) { c.AllowedOrigins = []string{"https://tools.example"} }), newFakeReads())
	body := `{"jsonrpc":"2.0","id":1,"method":"tools/list","params":{}}`
	for origin, want := range map[string]int{
		"https://evil.example": http.StatusForbidden, "null": http.StatusForbidden,
		"https://tools.example": http.StatusOK, "https://beacon.test": http.StatusOK, "": http.StatusOK,
	} {
		h := map[string]string{}
		if origin != "" {
			h["Origin"] = origin
		}
		if resp, _ := post(t, srv.URL, h, body); resp.StatusCode != want {
			t.Errorf("origin %q: want %d, got %d", origin, want, resp.StatusCode)
		}
	}
}

func TestRateLimitIsPerClient(t *testing.T) {
	srv := newTestServer(t, testConfig(t, func(c *config.MCPConfig) { c.RequestsPerMinute = 3 }), newFakeReads())
	body := `{"jsonrpc":"2.0","id":1,"method":"tools/list","params":{}}`
	var last *http.Response
	for range 4 {
		last, _ = post(t, srv.URL, nil, body)
	}
	if last.StatusCode != http.StatusTooManyRequests || last.Header.Get("Retry-After") == "" {
		t.Errorf("4th request: want 429 with Retry-After, got %d", last.StatusCode)
	}
}

func TestReadsCarryTheClientAddressAndNoKey(t *testing.T) {
	f := newFakeReads()
	f.json("/info", `{}`)
	srv := newTestServer(t, privateConfig(t), f)
	call(t, connect(t, srv.URL, testKey), "beacon_get_server_info", nil)
	r := f.last(t)
	if !strings.HasPrefix(r.RemoteAddr, "127.0.0.1") {
		t.Errorf("read RemoteAddr = %q, want the caller's", r.RemoteAddr)
	}
	if r.Header.Get("Authorization") != "" || r.Method != http.MethodGet || !strings.HasPrefix(r.URL.Path, "/api/v1/") {
		t.Errorf("read leaked credentials or left the public API: %s %s %v", r.Method, r.URL.Path, r.Header)
	}
}

func TestWritesRenewTheDeadline(t *testing.T) {
	rec := &deadlineRecorder{ResponseWriter: httptest.NewRecorder()}
	w := &deadlineWriter{ResponseWriter: rec, rc: http.NewResponseController(rec)}
	_, _ = w.Write([]byte("a"))
	_, _ = w.Write([]byte("b"))
	if rec.deadlines != 2 {
		t.Errorf("want a deadline per write, got %d", rec.deadlines)
	}
}

func TestA401NamesTheScheme(t *testing.T) {
	srv := newTestServer(t, privateConfig(t), newFakeReads())
	resp, _ := post(t, srv.URL, nil, `{}`)
	if resp.StatusCode != http.StatusUnauthorized || !strings.HasPrefix(resp.Header.Get("WWW-Authenticate"), "Bearer") {
		t.Errorf("%d %q", resp.StatusCode, resp.Header.Get("WWW-Authenticate"))
	}
}
