// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package ingest

import (
	"context"
	"log/slog"
	"runtime/debug"
	"strings"
	"sync"

	"github.com/MeshCore-Beacon/beacon-server/internal/metrics"
)

type messageQueue struct {
	mu              sync.Mutex
	lanes           []chan message
	bytes, maxBytes int
	dropped         uint64
	closed          bool
	done            chan struct{}
	cancel          context.CancelFunc
}

func newMessageQueue(workers, capacity, maxBytes int, handle func(context.Context, message)) *messageQueue {
	ctx, cancel := context.WithCancel(context.Background())
	q := &messageQueue{lanes: make([]chan message, workers), maxBytes: maxBytes, done: make(chan struct{}), cancel: cancel}
	var wg sync.WaitGroup
	for i := range q.lanes {
		lane := make(chan message, capacity)
		q.lanes[i] = lane
		wg.Go(func() {
			for m := range lane {
				// On timeout discard buffered messages, but release their accounting too.
				if ctx.Err() == nil {
					handleSafely(ctx, m, handle)
				}
				metrics.IngestQueueDepth.Dec()
				q.mu.Lock()
				q.bytes -= messageSize(m)
				q.mu.Unlock()
			}
		})
	}
	go func() { wg.Wait(); close(q.done) }()
	return q
}

// handleSafely keeps one bad message from killing the lane, and with it the process.
func handleSafely(ctx context.Context, m message, handle func(context.Context, message)) {
	defer func() {
		if r := recover(); r != nil {
			slog.Error("ingest handler panicked", "component", "ingest", "topic", m.Topic(), "panic", r, "stack", string(debug.Stack()))
		}
	}()
	handle(ctx, m)
}

func (q *messageQueue) enqueue(m message) bool {
	if len(m.Topic()) > 256 || len(m.Payload()) > maxEnvelopeBytes {
		metrics.IngestRejected.WithLabelValues("envelope_size").Inc()
		return false
	}
	// Keep status and packets from each observer in arrival order.
	parts := strings.SplitN(m.Topic(), "/", 4)
	key := m.Topic()
	if len(parts) == 4 {
		key = parts[2]
	}
	hash := uint32(2166136261)
	for i := range len(key) {
		c := key[i]
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		hash = (hash ^ uint32(c)) * 16777619
	}
	size := messageSize(m)
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return false
	}
	if size > q.maxBytes-q.bytes {
		q.dropped++
		metrics.IngestDropped.Inc()
		return false
	}
	// Counted before the send: the lane may finish the message (and decrement) before the send returns.
	metrics.IngestQueueDepth.Inc()
	select {
	case q.lanes[int(hash%uint32(len(q.lanes)))] <- m:
		q.bytes += size
		return true
	default:
		metrics.IngestQueueDepth.Dec()
		q.dropped++
		metrics.IngestDropped.Inc()
		return false
	}
}

// messageSize is what a queued message is charged against the byte budget: everything of it the queue holds.
func messageSize(m message) int {
	n := len(m.Topic()) + len(m.Payload())
	if s, ok := m.(sourced); ok {
		src := s.Source()
		n += len(src.Broker) + len(src.Host)
	}
	return n
}

func (q *messageQueue) takeDropped() uint64 {
	q.mu.Lock()
	defer q.mu.Unlock()
	n := q.dropped
	q.dropped = 0
	return n
}

func (q *messageQueue) close(ctx context.Context) error {
	q.mu.Lock()
	if !q.closed {
		q.closed = true
		for _, lane := range q.lanes {
			close(lane)
		}
	}
	q.mu.Unlock()
	select {
	case <-q.done:
		q.cancel()
		return nil
	case <-ctx.Done():
		q.cancel()
		<-q.done
		return ctx.Err()
	}
}
