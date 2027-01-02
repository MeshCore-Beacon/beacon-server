// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/MeshCore-Beacon/beacon-server/internal/config"
)

func TestLimits(t *testing.T) {
	l := newRateLimiter()
	now := time.Unix(1000, 0)
	l.now = func() time.Time { return now }
	for i := range 5 {
		if _, ok := l.take("a", 5); !ok {
			t.Fatalf("take %d refused", i)
		}
	}
	if wait, ok := l.take("a", 5); ok || wait < 1 || wait > 60 {
		t.Errorf("6th take: ok=%v wait=%d", ok, wait)
	}
	if _, ok := l.take("b", 5); !ok {
		t.Error("another client was limited")
	}
	now = now.Add(61 * time.Second)
	if _, ok := l.take("a", 5); !ok {
		t.Error("the window did not reset")
	}

	g := newGate(3, 2)
	leave1, _ := g.enter("a")
	g.enter("a")
	if _, ok := g.enter("a"); ok {
		t.Error("per-client cap not applied")
	}
	g.enter("b")
	if _, ok := g.enter("c"); ok {
		t.Error("total cap not applied")
	}
	leave1()
	if g.total != 2 {
		t.Errorf("total = %d after one leave", g.total)
	}
}

func TestOneCallMakesALimitedNumberOfReads(t *testing.T) {
	f := newFakeReads()
	f.json("/info", `{}`)
	s, err := newService(Options{Config: testConfig(t, nil), Reads: f})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := withBudget(context.Background(), caller{client: "ip:"})
	defer cancel()
	for i := range callMaxReads {
		if _, err := s.get(ctx, "/info", nil); err != nil {
			t.Fatalf("read %d: %v", i, err)
		}
	}
	var ce *callError
	if _, err := s.get(ctx, "/info", nil); !errors.As(err, &ce) || ce.Code != codeExhausted || f.count() != callMaxReads {
		t.Errorf("read %d: %v", callMaxReads, err)
	}
}

// One HTTP request can carry several calls, so each read must be charged on its own.
func TestEveryReadIsCharged(t *testing.T) {
	f := newFakeReads()
	f.json("/info", `{}`)
	srv := newTestServer(t, testConfig(t, func(c *config.MCPConfig) { c.RequestsPerMinute = 14 }), f)
	one := `{"jsonrpc":"2.0","id":%d,"method":"tools/call","params":{"name":"beacon_get_server_info","arguments":{}}}`
	batch := "[" + fmt.Sprintf(one, 1)
	for i := 2; i <= 10; i++ {
		batch += "," + fmt.Sprintf(one, i)
	}
	post(t, srv.URL, nil, batch+"]")
	post(t, srv.URL, nil, fmt.Sprintf(one, 11))
	post(t, srv.URL, nil, fmt.Sprintf(one, 12))
	// Ten messages leave four of the fourteen for what they read.
	if f.count() != 4 {
		t.Errorf("%d reads were served, want 4", f.count())
	}
}

// A few hundred bytes of batched list requests would otherwise get megabytes back for the price of one request.
func TestEveryMessageInABatchIsCharged(t *testing.T) {
	const one = `{"jsonrpc":"2.0","id":1,"method":"tools/list"}`
	for name, c := range map[string]struct {
		body string
		want []int // the statuses of the same request sent twice, on a budget of 5 a minute
	}{
		"fits once":       {"[" + one + "," + one + "," + one + "]", []int{200, 429}},
		"too many":        {"[" + strings.Repeat(one+",", 5) + one + "]", []int{429, 429}},
		"text after it":   {" \n[" + strings.Repeat(one+",", 5) + one + "] x", []int{429, 429}},
		"not countable":   {"[" + strings.Repeat(one+",", 5) + "\"\x01\"]", []int{400, 400}},
		"a single one":    {one, []int{200, 200}},
		"too large a one": {"[" + strings.Repeat(" ", maxBody) + one + "]", []int{413, 413}},
	} {
		srv := newTestServer(t, testConfig(t, func(c *config.MCPConfig) { c.RequestsPerMinute = 5 }), newFakeReads())
		for i, want := range c.want {
			if resp, body := post(t, srv.URL, nil, c.body); resp.StatusCode != want {
				t.Errorf("%s, request %d: %d %.200s, want %d", name, i+1, resp.StatusCode, body, want)
			}
		}
	}
}

func TestFullRateTableUsesASharedOverflowBudget(t *testing.T) {
	l := newRateLimiter()
	l.windows["ip:known"] = &rateWindow{start: l.now(), used: 10}
	for i := range maxRateClients {
		l.windows[fmt.Sprint("ip:", i)] = &rateWindow{start: l.now()}
	}
	l.swept = l.now()
	size := len(l.windows)
	// A charged window is not reset.
	if _, ok := l.take("ip:known", 10); ok {
		t.Error("a spent window got a fresh budget when the table filled")
	}
	// New addresses from one network are served from that network's shared budget, then refused;
	// none gets its own window.
	served := 0
	for i := range 10*overflowShare + 5 {
		if _, ok := l.take(fmt.Sprintf("ip:2001:db8:%x::", i), 10); ok {
			served++
		}
	}
	if served != 10*overflowShare || len(l.windows) != size+1 {
		t.Errorf("overflow served %d, table grew by %d", served, len(l.windows)-size)
	}
	// Another network is not affected by that one running out.
	if overflowBucket("ip:198.51.100.7") == overflowBucket("ip:2001:db8::1") {
		t.Skip("the two test networks hash to one bucket")
	}
	if _, ok := l.take("ip:198.51.100.7", 10); !ok {
		t.Error("an address on another network was refused")
	}
	// A keyed caller is always tracked on its own.
	if _, ok := l.take("key:bot", 10); !ok || l.windows["key:bot"] == nil {
		t.Error("a keyed caller was caught by the overflow")
	}
}

func TestCallsKeepTheirLimits(t *testing.T) {
	f := newFakeReads()
	entered, release := make(chan struct{}), make(chan struct{})
	f.routes["/info"] = func(*http.Request) (int, string) {
		entered <- struct{}{}
		<-release
		return 200, `{}`
	}
	srv := newTestServer(t, testConfig(t, func(c *config.MCPConfig) { c.MaxConcurrentPerClient = 1 }), f)
	cs := connect(t, srv.URL, "")
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = cs.CallTool(context.Background(), &sdk.CallToolParams{Name: "beacon_get_server_info"})
	}()
	<-entered
	env, res := call(t, cs, "beacon_get_node_history", map[string]any{"kind": "activity", "node": nodeA})
	if !res.IsError || env.Error.Code != codeExhausted || env.Error.RetryAfter == 0 {
		t.Errorf("second call: %+v", env.Error)
	}
	close(release)
	<-done

	ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()
	if _, err := settle(ctx, "x", nil, ctx.Err()); err.(*callError).Code != codeDeadlineExceeded {
		t.Errorf("deadline: %v", err)
	}
	if _, err := settle(context.Background(), "x", nil, fmt.Errorf("secret")); err.(*callError).Code != codeInternal || strings.Contains(err.Error(), "secret") {
		t.Errorf("internal: %v", err)
	}
}

// The area lists are read once per call, and no tool runs out of reads on its longest path.
func TestRegistryIsReadOncePerCall(t *testing.T) {
	f := newFakeReads()
	f.json("/stats/overview", overviewJSON(1767225600000, 0, 1))
	f.json("/stats/node-types", `[]`)
	srv := newTestServer(t, testConfig(t, nil), f)
	call(t, connect(t, srv.URL, ""), "beacon_compare", map[string]any{"kind": "areas", "a": "YOW", "b": "GOT"})
	n := 0
	for _, r := range f.requests {
		if strings.HasSuffix(r.URL.Path, "/iatas") {
			n++
		}
	}
	if n != 1 {
		t.Errorf("/iatas was read %d times", n)
	}
}
