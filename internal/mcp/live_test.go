// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"context"
	"net/http/httptest"
	"testing"
	"time"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/MeshCore-Beacon/beacon-server/internal/config"
	"github.com/MeshCore-Beacon/beacon-server/internal/hub"
)

func TestAmbiguousNameAsksTheUserWhenTheClientCan(t *testing.T) {
	f := newFakeReads()
	f.json("/nodes", `{"items":[{"id":"`+nodeA+`","name":"Ridge North"},{"id":"`+nodeB+`","name":"Ridge South"}]}`)
	f.json("/nodes/"+nodeB, `{"id":"`+nodeB+`","name":"Ridge South"}`)
	srv := newTestServer(t, testConfig(t, nil), f)

	asked := 0
	answer := &sdk.ElicitResult{Action: "accept", Content: map[string]any{"id": nodeB}}
	c := sdk.NewClient(&sdk.Implementation{Name: "test", Version: "1"}, &sdk.ClientOptions{
		ElicitationHandler: func(_ context.Context, req *sdk.ElicitRequest) (*sdk.ElicitResult, error) {
			asked++
			return answer, nil
		},
	})
	cs, err := c.Connect(context.Background(), &sdk.StreamableClientTransport{Endpoint: srv.URL}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer cs.Close()

	env, _ := call(t, cs, "beacon_get_node", map[string]any{"node": "ridge"})
	if asked != 1 || env.Status != "ok" || env.Scope["nodeId"] != nodeB {
		t.Fatalf("asked=%d status=%q scope=%v", asked, env.Status, env.Scope)
	}
	// A declined question falls back to the candidate list, and is not asked twice.
	asked, answer = 0, &sdk.ElicitResult{Action: "decline"}
	env, _ = call(t, cs, "beacon_get_node", map[string]any{"node": "ridge"})
	if asked != 1 || env.Status != "ambiguous" || len(env.Candidates) != 2 {
		t.Errorf("declined: asked=%d status=%q", asked, env.Status)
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

func TestChosenOnlyAcceptsAnIDForAStringArgument(t *testing.T) {
	tl := &tool{name: "x", args: []arg{argNode, argDetail, argLimit}}
	mk := func(state string, answer *sdk.ElicitResult) *sdk.CallToolRequest {
		return &sdk.CallToolRequest{Params: &sdk.CallToolParamsRaw{
			Arguments: []byte(`{"node":"ridge"}`), RequestState: state,
			InputResponses: sdk.InputResponseMap{choiceKey: answer},
		}}
	}
	ok := &sdk.ElicitResult{Action: "accept", Content: map[string]any{"id": nodeB}}
	if raw, answered := chosen(tl, mk("node", ok)); !answered || string(raw) != `{"node":"`+nodeB+`"}` {
		t.Errorf("a valid choice was not applied: %s", raw)
	}
	for name, req := range map[string]*sdk.CallToolRequest{
		"not a uuid":     mk("node", &sdk.ElicitResult{Action: "accept", Content: map[string]any{"id": "../admin"}}),
		"declined":       mk("node", &sdk.ElicitResult{Action: "decline"}),
		"unknown arg":    mk("admin", ok),
		"enum arg":       mk("detail", ok),
		"non-string arg": mk("limit", ok),
		"empty state":    mk("", ok),
	} {
		if raw, answered := chosen(tl, req); !answered || string(raw) != `{"node":"ridge"}` {
			t.Errorf("%s changed the arguments: %s", name, raw)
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
