// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package router

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/go-chi/chi/v5"

	"github.com/MeshCore-Beacon/beacon-server/internal/api"
	"github.com/MeshCore-Beacon/beacon-server/internal/config"
	"github.com/MeshCore-Beacon/beacon-server/internal/guards"
)

// MCP tools read through publicReads, so what it mounts is all they can ever reach.
func TestMCPReachesOnlyPublicReads(t *testing.T) {
	routes := 0
	err := chi.Walk(publicReads(nil, nil, Options{}, api.Info{}), func(method, route string, _ http.Handler, _ ...func(http.Handler) http.Handler) error {
		routes++
		route = strings.TrimPrefix(strings.ReplaceAll(route, "/*/", "/"), "/api/v1")
		if method != http.MethodGet {
			t.Errorf("MCP can reach a non-GET route: %s %s", method, route)
		}
		for _, private := range []string{"/admin", "/me", "/auth", "/ws-ticket"} {
			if route == private || strings.HasPrefix(route, private+"/") {
				t.Errorf("MCP can reach %s", route)
			}
		}
		return nil
	})
	if err != nil || routes == 0 {
		t.Fatalf("%d routes: %v", routes, err)
	}
}

func mcpCall(t *testing.T, h http.Handler, body string) (int, string) {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	req.RemoteAddr = "203.0.113.9:4000"
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec.Code, rec.Body.String()
}

// A tool call goes through the real router: the same handlers, parameter limits and guards as REST.
func TestMCPCallsTheRealHandlers(t *testing.T) {
	resolved, err := config.MCPConfig{Enabled: true}.Resolve()
	if err != nil {
		t.Fatal(err)
	}
	g := guards.New(guards.Options{Budget: "shadow"})
	h := New(nil, nil, nil, Options{MCP: resolved, Guards: g, ServerVersion: "9.9.9"})

	code, body := mcpCall(t, h, `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"beacon_get_server_info","arguments":{}}}`)
	if code != http.StatusOK || !strings.Contains(body, `\"serverVersion\":\"9.9.9\"`) {
		t.Fatalf("server info through /mcp: %d %s", code, body)
	}
	// The stub has no reader, so this read panics inside the handler; the call must fail cleanly.
	code, body = mcpCall(t, h, `{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"beacon_list_areas","arguments":{}}}`)
	if code != http.StatusOK || !strings.Contains(body, "INTERNAL") || !strings.Contains(body, `"isError":true`) {
		t.Errorf("a panicking read: %d %s", code, body)
	}
	req := httptest.NewRequest(http.MethodGet, "/mcp", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusMethodNotAllowed {
		t.Errorf("GET /mcp: want 405, got %d", rec.Code)
	}
}

func TestMCPIsOffByDefault(t *testing.T) {
	h := New(nil, nil, nil, Options{})
	if code, _ := mcpCall(t, h, `{"jsonrpc":"2.0","id":1,"method":"tools/list","params":{}}`); code != http.StatusNotFound {
		t.Errorf("want 404 with MCP off, got %d", code)
	}
}

// MCP reads go through the same list-parameter limit as REST, before any handler runs.
func TestPublicReadsKeepTheListParameterLimit(t *testing.T) {
	big := strings.TrimSuffix(strings.Repeat("AAA,", 1001), ",")
	req := httptest.NewRequest(http.MethodGet, "/api/v1/nodes?iatas="+big, nil)
	rec := httptest.NewRecorder()
	// A nil reader would panic if the request reached the handler.
	publicReads(nil, nil, Options{}, api.Info{}).ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "at most 1000 values") {
		t.Errorf("want 400 from the list limit, got %d %s", rec.Code, rec.Body.String())
	}
}
