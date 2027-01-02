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
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/MeshCore-Beacon/beacon-server/internal/api"
	"github.com/MeshCore-Beacon/beacon-server/internal/config"
)

// fakeReads stands in for the public read router: canned JSON by path, and a record of what was asked.
type fakeReads struct {
	mu       sync.Mutex
	routes   map[string]func(r *http.Request) (int, string)
	requests []*http.Request
	forget   bool // keep only the last request: a benchmark makes too many to hold
}

func newFakeReads() *fakeReads {
	f := &fakeReads{routes: map[string]func(r *http.Request) (int, string){}}
	f.json("/iatas", `[{"iata":"YOW"},{"iata":"YUL"},{"iata":"SEA"},{"iata":"PAE"},{"iata":"YKM"},{"iata":"GOT"},{"iata":"STO"}]`)
	f.json("/regions", `[{"id":1,"slug":"east-coast","name":"East Coast"}]`)
	return f
}

// entities answers lookups from a list, already ranked, the way the server does: by area when one is given.
func (f *fakeReads) entities(items ...api.EntityMatch) {
	f.routes["/entities"] = func(r *http.Request) (int, string) {
		q := r.URL.Query()
		limit, _ := strconv.Atoi(q.Get("limit"))
		found := api.EntityMatches{Items: []api.EntityMatch{}}
		for _, m := range items {
			if kind := q.Get("kind"); kind != "" && kind != m.Kind {
				continue
			}
			if want := q.Get("iatas"); want != "" && !slices.ContainsFunc(m.IATAs, func(c string) bool { return slices.Contains(strings.Split(want, ","), c) }) {
				continue
			}
			found.Items = append(found.Items, m)
		}
		if len(found.Items) > limit {
			found.Items, found.HasMore = found.Items[:limit], true
		}
		body, _ := json.Marshal(found)
		return http.StatusOK, string(body)
	}
}

func match(kind, id, name, matchType string, iatas ...string) api.EntityMatch {
	return api.EntityMatch{Kind: kind, ID: uuid.MustParse(id), Name: name, Type: "repeater", MatchType: matchType, IATAs: iatas, LastSeen: 1767225600000}
}

func (f *fakeReads) json(path, body string) {
	f.routes[path] = func(*http.Request) (int, string) { return http.StatusOK, body }
}

func (f *fakeReads) fail(path string, status int, body string) {
	f.routes[path] = func(*http.Request) (int, string) { return status, body }
}

func (f *fakeReads) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	if f.forget {
		f.requests = f.requests[:0]
	}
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

func testConfig(t testing.TB, mutate func(*config.MCPConfig)) config.ResolvedMCP {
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

// toolNames are the tools the server offers.
func toolNames(t *testing.T) map[string]bool {
	t.Helper()
	s, err := newService(Options{Config: testConfig(t, nil)})
	if err != nil {
		t.Fatal(err)
	}
	names := map[string]bool{}
	for _, tool := range s.tools {
		names[tool.Name] = true
	}
	return names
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

// call runs a tool and decodes its envelope from the text content, which has to say the same as the structured one.
func call(t *testing.T, cs *sdk.ClientSession, name string, arguments map[string]any) (envelope, *sdk.CallToolResult) {
	t.Helper()
	res, err := cs.CallTool(context.Background(), &sdk.CallToolParams{Name: name, Arguments: arguments})
	if err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	if len(res.Content) != 1 {
		t.Fatalf("%s: want one content block, got %d", name, len(res.Content))
	}
	text, ok := res.Content[0].(*sdk.TextContent)
	if !ok {
		t.Fatalf("%s: content is not text", name)
	}
	var env envelope
	if err := json.Unmarshal([]byte(text.Text), &env); err != nil {
		t.Fatalf("%s: envelope: %v\n%s", name, err, text.Text)
	}
	var structured, same any
	raw, _ := json.Marshal(res.StructuredContent)
	_, _ = json.Unmarshal(raw, &structured), json.Unmarshal([]byte(text.Text), &same)
	if !reflect.DeepEqual(structured, same) {
		t.Errorf("%s: the text is not the structured answer", name)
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

const (
	nodeA   = "11111111-1111-4111-8111-111111111111"
	nodeB   = "22222222-2222-4222-8222-222222222222"
	testKey = "0123456789abcdef0123456789abcdef-test"
)

func privateConfig(t *testing.T) config.ResolvedMCP {
	return testConfig(t, func(c *config.MCPConfig) {
		c.Keys = []config.MCPKeyConfig{{Name: "bot", Key: testKey}}
	})
}

type deadlineRecorder struct {
	http.ResponseWriter
	deadlines int
}

func (d *deadlineRecorder) SetWriteDeadline(time.Time) error { d.deadlines++; return nil }

const nodeC = "33333333-3333-4333-8333-333333333333"

const hourMs = int64(3600000)

func overviewJSON(since, total, revision int64, missing ...int64) string {
	body, _ := json.Marshal(api.StatsOverview{TotalPackets: 5, TotalObservations: total, WindowHours: 24 - len(missing),
		Since: since, Until: since + 24*hourMs, MissingHours: append([]int64{}, missing...), Revision: revision})
	return string(body)
}

const activityJSON = `{"windowStart":1767267421000,"windowEnd":1767271021000,"range":"1h","summary":{"observations":19,"distinctPackets":1,"lastHeardAt":1767270000000,"snrAvg":null},"points":[{"t":1767267000000,"observations":19,"snrAvg":4.5}],"latest":{"packetHash":"ab","heardAt":1767270000000}}`

func atoi(t *testing.T, s string) int {
	t.Helper()
	n, err := strconv.Atoi(s)
	if err != nil {
		t.Errorf("%q is not a number", s)
	}
	return n
}

// connectInMemory talks to a server without HTTP between. setup may add tools first.
func connectInMemory(t testing.TB, reads http.Handler, setup ...func(*service)) *sdk.ClientSession {
	t.Helper()
	s, err := newService(Options{Config: testConfig(t, nil), Reads: reads, ServerVersion: "9.9.9"})
	if err != nil {
		t.Fatal(err)
	}
	s.cfg.RequestsPerMinute = 1 << 30
	for _, add := range setup {
		add(s)
	}
	here, there := sdk.NewInMemoryTransports()
	if _, err := s.server.Connect(context.Background(), here, nil); err != nil {
		t.Fatal(err)
	}
	cs, err := sdk.NewClient(&sdk.Implementation{Name: "test", Version: "1"}, nil).Connect(context.Background(), there, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cs.Close() })
	return cs
}

// seriesJSON is an hourly series as the server sends one. Each of its first complete hours has the values of a busy
// network; the rest are missing.
func seriesJSON(since int64, hours, complete int) string {
	out := api.StatsSeries{Since: since, Until: since + int64(hours)*hourMs, Revision: 9, CompleteHours: complete, EarliestComplete: &since, Hours: []api.StatsSeriesHour{}}
	for i := range hours {
		h := api.StatsSeriesHour{Hour: since + int64(i)*hourMs, Status: "missing"}
		if i < complete {
			h.Status = "complete"
			h.Values = &api.StatsSeriesValues{Observations: 48211, UniquePackets: 3127, ActiveObservers: 214, ActiveIATAs: 31, ScopedPackets: 918, ActiveScopes: 12,
				MaxPathEntries: 27, SNRSum: 241055.75, SNRSamples: 48103, RSSISum: -4387201, RSSISamples: 48103}
			out.Summary.Observations += h.Values.Observations
			out.Summary.UniquePackets += h.Values.UniquePackets
		}
		out.Hours = append(out.Hours, h)
	}
	body, _ := json.Marshal(out)
	return string(body)
}
