// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package ingest

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"testing"
)

func props(kv ...string) func(yield func(key, value string) bool) {
	return func(yield func(key, value string) bool) {
		for i := 0; i+1 < len(kv); i += 2 {
			if !yield(kv[i], kv[i+1]) {
				return
			}
		}
	}
}

func sourceWorker() *Worker {
	return &Worker{cfg: Config{BrokerName: "mqtt1"}, log: slog.New(slog.NewTextHandler(io.Discard, nil))}
}

func TestSourceFromProperties(t *testing.T) {
	w := sourceWorker()
	for name, tc := range map[string]struct {
		in   []string
		want Source
	}{
		"both":               {[]string{"source-broker", "letsmesh", "source-host", "mqtt-us-v1.letsmesh.net"}, Source{"letsmesh", "mqtt-us-v1.letsmesh.net"}},
		"none":               {nil, Source{}},
		"other keys ignored": {[]string{"x", "y", "source-broker", "chicago_mqtt"}, Source{Broker: "chicago_mqtt"}},
		"first of a key":     {[]string{"source-broker", "a", "source-broker", "b", "source-host", "h.example", "source-host", "i.example"}, Source{"a", "h.example"}},
		"bad first is final": {[]string{"source-broker", "Bad Name", "source-broker", "good"}, Source{}},
		"upper case broker":  {[]string{"source-broker", "LetsMesh"}, Source{}},
		"dotted broker":      {[]string{"source-broker", "mqtt.example.net"}, Source{}},
		"long broker":        {[]string{"source-broker", strings.Repeat("a", 65)}, Source{}},
		"host with port":     {[]string{"source-host", "mqtt.example.net:1883"}, Source{}},
		"empty values":       {[]string{"source-broker", "", "source-host", ""}, Source{}},
	} {
		if got := w.sourceFrom(props(tc.in...)); got != tc.want {
			t.Errorf("%s: %+v, want %+v", name, got, tc.want)
		}
	}
}

func TestSourceBrokerNamesAreCapped(t *testing.T) {
	w := sourceWorker()
	for i := range maxSourceBrokers {
		if got := w.sourceFrom(props("source-broker", fmt.Sprintf("b%d", i))); got.Broker == "" {
			t.Fatalf("name %d refused", i)
		}
	}
	if got := w.sourceFrom(props("source-broker", "one-too-many", "source-host", "h.example")); got != (Source{Host: "h.example"}) {
		t.Fatalf("past the limit: %+v", got)
	}
	if got := w.sourceFrom(props("source-broker", "b0")); got.Broker != "b0" {
		t.Fatal("a known name still passes at the limit")
	}
}

func TestBrokerNameFallsBackToTheConnection(t *testing.T) {
	w := sourceWorker()
	if got := w.brokerName(context.Background()); got != "mqtt1" {
		t.Fatalf("direct: %q", got)
	}
	if got := w.brokerName(withSource(context.Background(), Source{Host: "h.example"})); got != "mqtt1" {
		t.Fatalf("host only: %q", got)
	}
	if got := w.brokerName(withSource(context.Background(), Source{Broker: "letsmesh"})); got != "letsmesh" {
		t.Fatalf("sourced: %q", got)
	}
}

// A sourced message reaches the handler with its source; a plain one has none.
func TestDispatchCarriesTheSource(t *testing.T) {
	w := sourceWorker()
	var got []Source
	w.polling = sinkFunc(func(ctx context.Context) { got = append(got, sourceOf(ctx)) })
	topic := "meshcore/YOW/" + strings.Repeat("ab", 32) + "/polling"
	w.handleMessageContext(context.Background(), v5Message{topic: topic, source: Source{"letsmesh", "h.example"}})
	w.handleMessageContext(context.Background(), v5Message{topic: topic})
	if len(got) != 2 || got[0] != (Source{"letsmesh", "h.example"}) || got[1] != (Source{}) {
		t.Fatalf("%+v", got)
	}
}

type sinkFunc func(ctx context.Context)

func (f sinkFunc) HandleClaim(ctx context.Context, _, _ string, _ []byte) { f(ctx) }
func (f sinkFunc) HandleReading(ctx context.Context, _ string, _ []byte)  { f(ctx) }
func (f sinkFunc) HandlePollKey(ctx context.Context, _ string, _ []byte)  { f(ctx) }
