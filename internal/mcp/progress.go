// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"context"
	"fmt"
	"sync"
	"time"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

type toolProgressKey struct{}

type toolProgress struct {
	mu        sync.Mutex
	completed int
	failed    bool
	notify    func(context.Context, int) error
}

const progressSendTimeout = 500 * time.Millisecond

func withToolProgress(ctx context.Context, req *sdk.CallToolRequest) context.Context {
	if req == nil || req.Params == nil || req.Session == nil {
		return ctx
	}
	token := req.Params.GetProgressToken()
	if token == nil {
		return ctx
	}
	switch req.Params.Name {
	case "beacon_diagnose_node", "beacon_analyze_crossings", "beacon_repeater_reach", "beacon_get_network_overview", "beacon_compare_nodes", "beacon_compare_areas":
	default:
		return ctx
	}
	return context.WithValue(ctx, toolProgressKey{}, &toolProgress{
		notify: func(ctx context.Context, completed int) error {
			// Total is intentionally omitted: backend work can depend on previous results.
			return req.Session.NotifyProgress(ctx, &sdk.ProgressNotificationParams{
				ProgressToken: token,
				Progress:      float64(completed),
				Message:       fmt.Sprintf("%d data lookup(s) completed", completed),
			})
		},
	})
}

func reportReadProgress(ctx context.Context) {
	p, _ := ctx.Value(toolProgressKey{}).(*toolProgress)
	if p == nil || ctx.Err() != nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if ctx.Err() != nil || p.failed {
		return
	}
	p.completed++
	// Best effort: a stalled notification must not spend the tool's read
	// deadline or trigger another notification attempt on each lookup.
	sendCtx, cancel := context.WithTimeout(ctx, progressSendTimeout)
	defer cancel()
	if err := p.notify(sendCtx, p.completed); err != nil {
		p.failed = true
	}
}
