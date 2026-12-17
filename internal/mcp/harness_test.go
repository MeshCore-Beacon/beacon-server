// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/MeshCore-Beacon/beacon-server/internal/config"
)

// fakeReads stands in for the public read router: canned JSON by path, and a record of what was asked.
type fakeReads struct {
	mu       sync.Mutex
	routes   map[string]func(r *http.Request) (int, string)
	requests []*http.Request
}

func newFakeReads() *fakeReads {
	return &fakeReads{routes: map[string]func(r *http.Request) (int, string){}}
}

func (f *fakeReads) json(path, body string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.routes[path] = func(*http.Request) (int, string) { return http.StatusOK, body }
}

func (f *fakeReads) fail(path string, status int, body string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.routes[path] = func(*http.Request) (int, string) { return status, body }
}

func (f *fakeReads) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	f.requests = append(f.requests, r)
	h := f.routes[strings.TrimPrefix(r.URL.Path, "/api/v1")]
	f.mu.Unlock()
	if h == nil {
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"error":{"code":"not_found","message":"not found"}}`))
		return
	}
	status, body := h(r)
	if status == http.StatusServiceUnavailable {
		w.Header().Set("Retry-After", "30")
	}
	w.WriteHeader(status)
	_, _ = w.Write([]byte(body))
}

func (f *fakeReads) last(t *testing.T) *http.Request {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.requests) == 0 {
		t.Fatal("no read was made")
	}
	return f.requests[len(f.requests)-1]
}

func (f *fakeReads) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.requests)
}

func testConfig(t *testing.T, mutate func(*config.MCPConfig)) config.ResolvedMCP {
	t.Helper()
	c := config.MCPConfig{Enabled: true, RequestsPerMinute: 1000}
	if mutate != nil {
		mutate(&c)
	}
	r, err := c.Resolve()
	if err != nil {
		t.Fatalf("resolve config: %v", err)
	}
	return r
}

func newTestServer(t *testing.T, cfg config.ResolvedMCP, reads http.Handler) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(New(Options{Config: cfg, Reads: reads, ServerVersion: "9.9.9", WebURL: "https://beacon.test"}))
	t.Cleanup(srv.Close)
	return srv
}

type keyTransport struct{ key string }

func (k keyTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if k.key != "" {
		r = r.Clone(r.Context())
		r.Header.Set("Authorization", "Bearer "+k.key)
	}
	return http.DefaultTransport.RoundTrip(r)
}

func connect(t *testing.T, url, key string) *sdk.ClientSession {
	t.Helper()
	c := sdk.NewClient(&sdk.Implementation{Name: "test", Version: "1"}, nil)
	cs, err := c.Connect(context.Background(), &sdk.StreamableClientTransport{
		Endpoint: url, HTTPClient: &http.Client{Transport: keyTransport{key}},
	}, nil)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(func() { _ = cs.Close() })
	return cs
}

// call runs a tool and decodes its envelope from the text content.
func call(t *testing.T, cs *sdk.ClientSession, name string, arguments map[string]any) (envelope, *sdk.CallToolResult) {
	t.Helper()
	res, err := cs.CallTool(context.Background(), &sdk.CallToolParams{Name: name, Arguments: arguments})
	if err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	if len(res.Content) == 0 {
		t.Fatalf("%s: missing text content", name)
	}
	text, ok := res.Content[0].(*sdk.TextContent)
	if !ok {
		t.Fatalf("%s: content is not text", name)
	}
	var env envelope
	if err := json.Unmarshal([]byte(text.Text), &env); err != nil {
		t.Fatalf("%s: envelope: %v\n%s", name, err, text.Text)
	}
	// Both representations are part of the tool contract; compare decoded JSON
	// instead of depending on key order or the SDK's concrete map type.
	body, err := json.Marshal(res.StructuredContent)
	var structured, textual any
	if err != nil || json.Unmarshal(body, &structured) != nil || json.Unmarshal([]byte(text.Text), &textual) != nil || !reflect.DeepEqual(structured, textual) {
		t.Fatalf("%s: structured content differs from text: %s vs %s", name, body, text.Text)
	}
	// The server advertises only the envelope; hold every real result to the
	// tool's full output contract here.
	if err := checkOutput(name, body); err != nil {
		t.Fatalf("%s: result breaks its output contract: %v\n%s", name, err, body)
	}
	for _, block := range res.Content[1:] {
		link, ok := block.(*sdk.ResourceLink)
		if !ok || link.URI != env.Links["resource"] {
			t.Fatalf("%s: unexpected resource link: %v", name, block)
		}
	}
	return env, res
}

// post sends one raw JSON-RPC request, for the things the SDK client does not expose.
func post(t *testing.T, url string, headers map[string]string, body string) (*http.Response, string) {
	t.Helper()
	req, _ := http.NewRequest(http.MethodPost, url, bytes.NewBufferString(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("post: %v", err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	return resp, string(raw)
}
