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
	var leave []func()
	for _, step := range []struct {
		client string
		want   bool
	}{{"a", true}, {"a", true}, {"a", false}, {"b", true}, {"c", false}} {
		free, ok := st.enter(step.client)
		if ok != step.want {
			t.Errorf("stream for %s: admitted %v, want %v", step.client, ok, step.want)
		}
		if ok {
			leave = append(leave, free)
		}
	}
	if st.client == nil {
		t.Error("the hub was not joined while streams are open")
	}
	for _, free := range leave {
		free()
	}
	if st.open != 0 || st.client != nil || st.slots.total != 0 || len(st.slots.perClient) != 0 {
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
