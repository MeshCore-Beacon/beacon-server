// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"context"
	"testing"
	"time"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/MeshCore-Beacon/beacon-server/internal/config"
)

func TestProgressNotificationsOverHTTP(t *testing.T) {
	f := newFakeReads()
	for _, id := range []string{nodeA, nodeB} {
		f.json("/nodes/"+id, `{"id":"`+id+`"}`)
		f.json("/nodes/"+id+"/activity", `{"summary":{"heard":0},"points":[]}`)
	}
	srv := newTestServer(t, testConfig(t, func(c *config.MCPConfig) { c.Progress = true }), f)
	updates := make(chan sdk.ProgressNotificationParams, 8)
	client := sdk.NewClient(&sdk.Implementation{Name: "test", Version: "1"}, &sdk.ClientOptions{
		ProgressNotificationHandler: func(_ context.Context, req *sdk.ProgressNotificationClientRequest) {
			updates <- *req.Params
		},
	})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cs, err := client.Connect(ctx, &sdk.StreamableClientTransport{Endpoint: srv.URL}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer cs.Close()
	p := &sdk.CallToolParams{Name: "beacon_compare_nodes", Arguments: map[string]any{"nodeA": nodeA, "nodeB": nodeB}}
	p.SetProgressToken("compare")
	res, err := cs.CallTool(ctx, p)
	if err != nil || res.IsError {
		t.Fatalf("comparison result: %+v, %v", res, err)
	}
	for i := 1; i <= 4; i++ {
		select {
		case update := <-updates:
			if update.ProgressToken != "compare" || update.Progress != float64(i) {
				t.Fatalf("progress %d: %+v", i, update)
			}
		case <-ctx.Done():
			t.Fatalf("missing progress notification %d", i)
		}
	}
}

func TestPrivateDiscoveryAndReadCachePolicyOverHTTP(t *testing.T) {
	f := newFakeReads()
	f.json("/info", `{"serverVersion":"9.9.9","features":{"polling":true,"accounts":"off"},"display":{"temperatureUnit":"c","distanceUnit":"metric"},"limits":{"atlas":20}}`)
	srv := newTestServer(t, privateConfig(t), f)
	cs := connect(t, srv.URL, testKey)
	ctx := context.Background()
	discover, err := cs.Discover(ctx, nil)
	if err != nil || discover.CacheScope != "private" || discover.TTLMs <= 0 {
		t.Fatalf("discovery cache: %+v, %v", discover, err)
	}
	list, err := cs.ListTools(ctx, nil)
	if err != nil || list.CacheScope != "private" || list.TTLMs <= 0 {
		t.Fatalf("tools cache: %+v, %v", list, err)
	}
	read, err := cs.ReadResource(ctx, &sdk.ReadResourceParams{URI: "beacon://server/info"})
	if err != nil || read.CacheScope != "private" || read.TTLMs != 0 {
		t.Fatalf("dynamic resource cache: %+v, %v", read, err)
	}
	skill, err := cs.ReadResource(ctx, &sdk.ReadResourceParams{URI: "skill://beacon-basics/SKILL.md"})
	if err != nil || skill.CacheScope != "private" || skill.TTLMs <= 0 {
		t.Fatalf("skill cache: %+v, %v", skill, err)
	}
}
