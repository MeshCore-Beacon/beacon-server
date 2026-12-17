// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package mcp

import (
	"context"
	"encoding/json"
	"hash/fnv"
	"net/netip"
	"strconv"
	"strings"
	"sync"
	"time"
)

// rateLimiter is a per-client fixed one-minute window. The guards only observe database time, so
// this is the hard cap on what MCP may ask of the server.
type rateLimiter struct {
	mu      sync.Mutex
	now     func() time.Time
	windows map[string]*rateWindow
	swept   time.Time
}

type rateWindow struct {
	start time.Time
	used  int
}

const (
	maxRateClients = 100000
	// overflowShare is how many clients' worth of budget one overflow bucket holds.
	overflowShare   = 20
	overflowBuckets = 256
)

// overflowBucket maps a client to one of a fixed number of shared windows by its network: the /16
// of an IPv4 address, the /32 of an IPv6 one.
func overflowBucket(client string) string {
	prefix := client
	if addr, err := netip.ParseAddr(strings.TrimPrefix(client, "ip:")); err == nil {
		bits := 32
		if addr.Unmap().Is4() {
			bits = 16
		}
		if p, err := addr.Unmap().Prefix(bits); err == nil {
			prefix = p.String()
		}
	}
	h := fnv.New32a()
	_, _ = h.Write([]byte(prefix))
	return "overflow:" + strconv.Itoa(int(h.Sum32()%overflowBuckets))
}

func newRateLimiter() *rateLimiter {
	return &rateLimiter{now: time.Now, windows: map[string]*rateWindow{}}
}

// take spends cost from client's minute. When the minute is spent it reports how many seconds are left.
func (l *rateLimiter) take(client string, perMinute, cost int) (retryAfter int, ok bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	if now.Sub(l.swept) > time.Minute || len(l.windows) >= maxRateClients && now.Sub(l.swept) > 5*time.Second {
		for k, w := range l.windows {
			if now.Sub(w.start) > time.Minute {
				delete(l.windows, k)
			}
		}
		l.swept = now
	}
	w := l.windows[client]
	if w == nil || now.Sub(w.start) >= time.Minute {
		if w == nil && len(l.windows) >= maxRateClients && !strings.HasPrefix(client, "key:") {
			// Too many addresses to track this minute. Windows already charged stay as they are.
			// Addresses with no window share an overflow budget with their network neighbours
			// until the sweep frees room, so a sender with a large address range uses up its own
			// bucket: it cannot lock others out, nor mint itself new budgets.
			client, perMinute = overflowBucket(client), perMinute*overflowShare
			w = l.windows[client]
		}
	}
	if w == nil || now.Sub(w.start) >= time.Minute {
		w = &rateWindow{start: now}
		l.windows[client] = w
	}
	if w.used+cost > perMinute {
		return int((time.Minute - now.Sub(w.start) + time.Second - 1) / time.Second), false
	}
	w.used += cost
	return 0, true
}

// gate bounds how much work runs at once: a total and a share per client.
type gate struct {
	mu        sync.Mutex
	total     int
	perClient map[string]int
	max       int
	maxEach   int
}

func newGate(max, maxEach int) *gate {
	return &gate{perClient: map[string]int{}, max: max, maxEach: maxEach}
}

// enter takes a slot or reports that none is free; it never queues, so a flood cannot pile up.
func (g *gate) enter(client string) (leave func(), ok bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.total >= g.max || g.perClient[client] >= g.maxEach {
		return nil, false
	}
	g.total++
	g.perClient[client]++
	var once sync.Once
	return func() {
		once.Do(func() {
			g.mu.Lock()
			defer g.mu.Unlock()
			g.total--
			if g.perClient[client]--; g.perClient[client] <= 0 {
				delete(g.perClient, client)
			}
		})
	}, true
}

func (g *gate) active() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.total
}

// Limits on one tool call, resource read or prompt.
const (
	callDeadline   = 25 * time.Second
	callMaxReads   = 8       // REST reads one call may make
	readMaxBytes   = 4 << 20 // largest REST response a call will hold
	resultMaxBytes = 96 << 10
)

// budget is what one call has left.
type budget struct {
	mu     sync.Mutex
	reads  int
	caller caller
	// Immutable reference catalogues are reused only within this tool call.
	catalogues map[string]json.RawMessage
}

type budgetKey struct{}

func withBudget(ctx context.Context, c caller) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithTimeout(ctx, callDeadline)
	return context.WithValue(ctx, budgetKey{}, &budget{reads: callMaxReads, caller: c}), cancel
}

func budgetFrom(ctx context.Context) *budget {
	b, _ := ctx.Value(budgetKey{}).(*budget)
	return b
}

// remainingReads is a snapshot used to stop optional work before exhausting the budget.
func (b *budget) remainingReads() int {
	if b == nil {
		return 0
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.reads
}

// spendRead counts one REST read against the call's allowance.
func (b *budget) spendRead() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.reads <= 0 {
		return false
	}
	b.reads--
	return true
}
