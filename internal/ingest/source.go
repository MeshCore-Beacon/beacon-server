// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package ingest

import (
	"context"
	"sync"
)

// The two MQTT 5 user properties a rebroadcaster sets on every message it forwards.
const (
	propSourceBroker = "source-broker"
	propSourceHost   = "source-host"
)

// maxSourceBrokers bounds how many distinct broker names one process accepts, so a broken rebroadcaster cannot
// grow the broker lists without end. A real one forwards from a few dozen brokers.
const maxSourceBrokers = 256

// Source is where a rebroadcaster says a message first arrived. Both fields are empty on a direct connection.
type Source struct {
	Broker string // short name of the source broker
	Host   string // host the message arrived on, lowercase, no port
}

// message is what the queue and the dispatcher need from either MQTT client.
type message interface {
	Topic() string
	Payload() []byte
}

// sourced is a message that came through a rebroadcaster.
type sourced interface {
	Source() Source
}

type sourceKey struct{}

func withSource(ctx context.Context, s Source) context.Context {
	if s == (Source{}) {
		return ctx
	}
	return context.WithValue(ctx, sourceKey{}, s)
}

func sourceOf(ctx context.Context) Source {
	s, _ := ctx.Value(sourceKey{}).(Source)
	return s
}

// brokerName is the broker a message is recorded under: the rebroadcaster's source name, or this connection's own.
func (w *Worker) brokerName(ctx context.Context) string {
	if b := sourceOf(ctx).Broker; b != "" {
		return b
	}
	return w.cfg.BrokerName
}

// ValidBrokerName accepts 1 to 64 characters of a-z, 0-9, underscore or hyphen: the shape of a broker name, whether
// a rebroadcaster sends it or the operator gives a connection one.
func ValidBrokerName(s string) bool {
	if len(s) < 1 || len(s) > 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c < 'a' || c > 'z') && (c < '0' || c > '9') && c != '_' && c != '-' {
			return false
		}
	}
	return true
}

// validSourceHost accepts a lowercase host name of up to 253 characters with no port.
func validSourceHost(s string) bool {
	if len(s) < 1 || len(s) > 253 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c < 'a' || c > 'z') && (c < '0' || c > '9') && c != '.' && c != '-' {
			return false
		}
	}
	return true
}

// sourceNames remembers the broker names accepted so far.
type sourceNames struct {
	mu     sync.Mutex
	names  map[string]struct{}
	warned bool
}

// accept reports whether name may be used: one already seen, or a new one while there is room. full is true the
// first time a name is turned away.
func (n *sourceNames) accept(name string) (ok, full bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if _, seen := n.names[name]; seen {
		return true, false
	}
	if len(n.names) >= maxSourceBrokers {
		full = !n.warned
		n.warned = true
		return false, full
	}
	if n.names == nil {
		n.names = map[string]struct{}{}
	}
	n.names[name] = struct{}{}
	return true, false
}

// sourceFrom reads the two properties; the first of each key wins and a value that does not fit is ignored.
func (w *Worker) sourceFrom(get func(yield func(key, value string) bool)) Source {
	var s Source
	var haveBroker, haveHost bool
	get(func(key, value string) bool {
		switch key {
		case propSourceBroker:
			if !haveBroker {
				haveBroker = true
				if ValidBrokerName(value) {
					ok, full := w.sources.accept(value)
					if ok {
						s.Broker = value
					} else if full {
						w.log.Error("too many source broker names; new ones are recorded under this connection's name", "limit", maxSourceBrokers)
					}
				}
			}
		case propSourceHost:
			if !haveHost {
				haveHost = true
				if validSourceHost(value) {
					s.Host = value
				}
			}
		}
		return !(haveBroker && haveHost)
	})
	return s
}
