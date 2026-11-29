// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package ingest

import "testing"

// A subscribe that finishes after its connection ended must not mark the worker connected.
func TestV5StateIgnoresALateSubscribe(t *testing.T) {
	var s v5State
	first := s.begin()
	s.subscribed(first)
	if !s.isUp() {
		t.Fatal("subscribed connection is not up")
	}
	s.end()
	if s.isUp() {
		t.Fatal("up after the connection ended")
	}
	// The old connection's subscribe goroutine resumes now.
	slow := s.begin()
	s.end()
	s.subscribed(slow)
	if s.isUp() {
		t.Fatal("a subscribe from a dead connection marked the worker up")
	}
	// And one from the connection before the current one.
	old := s.begin()
	current := s.begin()
	s.subscribed(old)
	if s.isUp() {
		t.Fatal("a subscribe from the previous connection marked the worker up")
	}
	s.subscribed(current)
	if !s.isUp() {
		t.Fatal("the current connection's subscribe did not")
	}
}

func TestMessageSizeCountsTheSource(t *testing.T) {
	plain := v5Message{topic: "meshcore/YOW/x/packets", payload: []byte("abcd")}
	sourced := plain
	sourced.source = Source{Broker: "letsmesh", Host: "mqtt.example.net"}
	if messageSize(plain) != len(plain.topic)+4 {
		t.Fatalf("plain: %d", messageSize(plain))
	}
	if got, want := messageSize(sourced), messageSize(plain)+len("letsmesh")+len("mqtt.example.net"); got != want {
		t.Fatalf("sourced: %d, want %d", got, want)
	}
}
