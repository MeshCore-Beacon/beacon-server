// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/MeshCore-Beacon/beacon-server/internal/config"
	"github.com/MeshCore-Beacon/beacon-server/internal/hub"
)

func TestAmbiguousNameAsksTheUserWhenTheClientCan(t *testing.T) {
	f := newFakeReads()
	f.json("/nodes", `{"items":[{"id":"`+nodeA+`","name":"Ridge North"},{"id":"`+nodeB+`","name":"Ridge South"}],"hasMore":false}`)
	f.json("/nodes/"+nodeB, `{"id":"`+nodeB+`","name":"Ridge South"}`)
	srv := newTestServer(t, testConfig(t, nil), f)

	var asked atomic.Int32
	var answer atomic.Pointer[sdk.ElicitResult]
	answer.Store(&sdk.ElicitResult{Action: "accept", Content: map[string]any{"id": nodeB}})
	c := sdk.NewClient(&sdk.Implementation{Name: "test", Version: "1"}, &sdk.ClientOptions{
		ElicitationHandler: func(_ context.Context, req *sdk.ElicitRequest) (*sdk.ElicitResult, error) {
			asked.Add(1)
			return answer.Load(), nil
		},
	})
	cs, err := c.Connect(context.Background(), &sdk.StreamableClientTransport{Endpoint: srv.URL}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer cs.Close()

	env, _ := call(t, cs, "beacon_get_node", map[string]any{"node": "ridge", "onAmbiguous": "ask_user"})
	if asked.Load() != 1 || env.Status != "ok" || env.Scope["nodeId"] != nodeB {
		t.Fatalf("asked=%d status=%q scope=%v", asked.Load(), env.Status, env.Scope)
	}
	// Without opt-in, return candidates even to a capable client.
	asked.Store(0)
	env, _ = call(t, cs, "beacon_get_node", map[string]any{"node": "ridge"})
	if asked.Load() != 0 || env.Status != "ambiguous" || len(env.Candidates) != 2 {
		t.Fatalf("default resolution: asked=%d env=%+v", asked.Load(), env)
	}
	// A declined question does not trigger a second elicitation.
	asked.Store(0)
	answer.Store(&sdk.ElicitResult{Action: "decline"})
	env, _ = call(t, cs, "beacon_get_node", map[string]any{"node": "ridge", "onAmbiguous": "ask_user"})
	if asked.Load() != 1 || env.Status != "ambiguous" {
		t.Errorf("declined: asked=%d status=%q", asked.Load(), env.Status)
	}
	// An incomplete candidate page must not be presented as a forced choice.
	asked.Store(0)
	f.json("/nodes", `{"items":[{"id":"`+nodeA+`","name":"Ridge North"},{"id":"`+nodeB+`","name":"Ridge South"}],"hasMore":true,"nextPageCursor":"more"}`)
	env, _ = call(t, cs, "beacon_get_node", map[string]any{"node": "ridge", "onAmbiguous": "ask_user"})
	if asked.Load() != 0 || env.Status != "ambiguous" || env.Page == nil || !env.Page.Truncated {
		t.Fatalf("incomplete candidates: asked=%d env=%+v", asked.Load(), env)
	}
}

func liveServer(t *testing.T, mutate func(*config.MCPConfig)) (*httptest.Server, *hub.Hub) {
	t.Helper()
	h := hub.New()
	go h.Run()
	cfg := testConfig(t, func(c *config.MCPConfig) {
		c.Subscriptions.Debounce.Duration = 20 * time.Millisecond
		if mutate != nil {
			mutate(c)
		}
	})
	srv := httptest.NewServer(New(Options{Config: cfg, Reads: newFakeReads(), Hub: h, ServerVersion: "9.9.9"}))
	t.Cleanup(srv.Close)
	return srv, h
}

func TestSubscribedNodeGetsAnUpdateNotice(t *testing.T) {
	srv, h := liveServer(t, nil)
	updated := make(chan string, 8)
	c := sdk.NewClient(&sdk.Implementation{Name: "test", Version: "1"}, &sdk.ClientOptions{
		ResourceUpdatedHandler: func(_ context.Context, req *sdk.ResourceUpdatedNotificationRequest) {
			updated <- req.Params.URI
		},
	})
	cs, err := c.Connect(context.Background(), &sdk.StreamableClientTransport{Endpoint: srv.URL}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer cs.Close()
	ctx := context.Background()
	if err := cs.Subscribe(ctx, &sdk.SubscribeParams{URI: "beacon://nodes/" + nodeA}); err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	// A packet is not watchable with traffic hints off; asking for it must not break the stream.
	if err := cs.Subscribe(ctx, &sdk.SubscribeParams{URI: "beacon://packets/aabbccdd00112233"}); err != nil {
		t.Fatalf("subscribe to a packet: %v", err)
	}
	deadline := time.After(3 * time.Second)
	tick := time.NewTicker(30 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case uri := <-updated:
			if uri != "beacon://nodes/"+nodeA {
				t.Errorf("notice for %s", uri)
			}
			return
		case <-tick.C:
			// Another node changes too; only the watched one may be reported.
			h.Broadcast(hub.Event{Type: hub.EventNodeUpdate, Payload: []byte(`{"nodeId":"` + nodeB + `"}`)})
			h.Broadcast(hub.Event{Type: hub.EventNodeUpdate, Payload: []byte(`{"nodeId":"` + nodeA + `"}`)})
		case <-deadline:
			t.Fatal("no update notice arrived")
		}
	}
}

func TestStreamCapIsEnforced(t *testing.T) {
	h := hub.New()
	go h.Run()
	cfg := testConfig(t, func(c *config.MCPConfig) {
		c.Subscriptions.MaxStreams, c.Subscriptions.MaxStreamsPerClient = 3, 2
	})
	st := newStreams(&service{cfg: cfg, hub: h})
	if !st.enter("a") || !st.enter("a") {
		t.Fatal("streams within the cap were refused")
	}
	if st.enter("a") {
		t.Error("per-client stream cap not applied")
	}
	if !st.enter("b") || st.enter("c") {
		t.Error("total stream cap not applied")
	}
	if st.client == nil {
		t.Error("the hub was not joined while streams are open")
	}
	st.leave("a")
	st.leave("a")
	st.leave("b")
	if st.open != 0 || st.client != nil || len(st.perClient) != 0 {
		t.Errorf("streams did not unwind: open=%d", st.open)
	}
}

func TestWatchableResources(t *testing.T) {
	off := &service{cfg: testConfig(t, nil)}
	on := &service{cfg: testConfig(t, func(c *config.MCPConfig) { c.Subscriptions.Traffic = true })}
	for uri, want := range map[string][2]bool{
		"beacon://nodes/" + nodeA:                {true, true},
		"beacon://observers/" + nodeA:            {true, true},
		"beacon://packets/aabbccdd00112233":      {false, true},
		"beacon://channels/7":                    {false, true},
		"beacon://nodes/" + nodeA + "/telemetry": {false, false},
		"beacon://server/info":                   {false, false},
		"beacon://nodes/*":                       {false, false},
	} {
		if off.watchable(uri) != want[0] || on.watchable(uri) != want[1] {
			t.Errorf("%s: off=%v on=%v", uri, off.watchable(uri), on.watchable(uri))
		}
	}
}

func TestEventURIs(t *testing.T) {
	cases := map[string]hub.Event{
		"beacon://nodes/" + nodeA:     {Type: hub.EventNodeUpdate, Payload: []byte(`{"nodeId":"` + nodeA + `"}`)},
		"beacon://observers/" + nodeB: {Type: hub.EventObserverStatus, ObserverID: nodeB},
		"beacon://packets/aabbccdd":   {Type: hub.EventPacketObservation, Payload: []byte(`{"packetHash":"aabbccdd"}`)},
		"beacon://channels/7":         {Type: hub.EventChannelMessage, Payload: []byte(`{"channelId":7}`)},
		"":                            {Type: hub.EventNodeUpdate, Payload: []byte(`not json`)},
	}
	for want, evt := range cases {
		if got := eventURI(evt); got != want {
			t.Errorf("%s: got %q, want %q", evt.Type, got, want)
		}
	}
}

func TestComparisonSupportsSuccessiveInteractiveChoices(t *testing.T) {
	f := newFakeReads()
	f.json("/nodes", `{"items":[{"id":"`+nodeA+`","name":"North"},{"id":"`+nodeB+`","name":"South"}],"hasMore":false}`)
	f.json("/nodes/"+nodeA, `{"id":"`+nodeA+`"}`)
	f.json("/nodes/"+nodeB, `{"id":"`+nodeB+`"}`)
	f.json("/nodes/"+nodeA+"/activity", `{"summary":{"heard":0},"points":[]}`)
	f.json("/nodes/"+nodeB+"/activity", `{"summary":{"heard":0},"points":[]}`)
	srv := newTestServer(t, testConfig(t, nil), f)
	var asked atomic.Int32
	c := sdk.NewClient(&sdk.Implementation{Name: "test", Version: "1"}, &sdk.ClientOptions{
		ElicitationHandler: func(_ context.Context, _ *sdk.ElicitRequest) (*sdk.ElicitResult, error) {
			id := nodeA
			if asked.Add(1) > 1 {
				id = nodeB
			}
			return &sdk.ElicitResult{Action: "accept", Content: map[string]any{"id": id}}, nil
		},
	})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cs, err := c.Connect(ctx, &sdk.StreamableClientTransport{Endpoint: srv.URL}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer cs.Close()
	env, res := call(t, cs, "beacon_compare_nodes", map[string]any{"nodeA": "ridge", "nodeB": "hill", "onAmbiguous": "ask_user"})
	if res.IsError || env.Status != "ok" || asked.Load() != 2 || env.Scope["nodeAId"] != nodeA || env.Scope["nodeBId"] != nodeB {
		t.Fatalf("comparison: asked=%d env=%+v", asked.Load(), env)
	}
}

func TestDisabledSubscriptionsWithHub(t *testing.T) {
	srv, _ := liveServer(t, func(c *config.MCPConfig) {
		off := false
		c.Subscriptions.Enabled = &off
	})
	_, body := post(t, srv.URL, nil, `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"test","version":"1"}}}`)
	var result struct {
		Result struct {
			Capabilities struct {
				Resources *struct {
					Subscribe bool `json:"subscribe"`
				} `json:"resources"`
			} `json:"capabilities"`
		} `json:"result"`
	}
	if err := json.Unmarshal([]byte(body), &result); err != nil || result.Result.Capabilities.Resources == nil || result.Result.Capabilities.Resources.Subscribe {
		t.Fatalf("disabled subscription capability: %s (%v)", body, err)
	}
}

func TestLegacySubscriptionsAreNotAdvertisedOrAcceptedWithHub(t *testing.T) {
	srv, _ := liveServer(t, nil)
	_, body := post(t, srv.URL, nil, `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"legacy","version":"1"}}}`)
	var result struct {
		Result struct {
			Capabilities struct {
				Resources *struct {
					Subscribe bool `json:"subscribe"`
				} `json:"resources"`
			} `json:"capabilities"`
		} `json:"result"`
	}
	if err := json.Unmarshal([]byte(body), &result); err != nil || result.Result.Capabilities.Resources == nil || result.Result.Capabilities.Resources.Subscribe {
		t.Fatalf("legacy initialize advertises subscription support: %s (%v)", body, err)
	}
	_, body = post(t, srv.URL, map[string]string{"MCP-Protocol-Version": "2025-03-26"}, `{"jsonrpc":"2.0","id":2,"method":"resources/subscribe","params":{"uri":"beacon://nodes/`+nodeA+`"}}`)
	var refused struct {
		Error json.RawMessage `json:"error"`
	}
	if err := json.Unmarshal([]byte(body), &refused); err != nil || len(refused.Error) == 0 || string(refused.Error) == "null" {
		t.Fatalf("legacy subscribe was not refused: %s (%v)", body, err)
	}
}
