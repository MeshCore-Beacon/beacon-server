// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package ingest

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/eclipse/paho.golang/autopaho"
	"github.com/eclipse/paho.golang/paho"
)

// startMosquitto runs a throwaway local broker and returns its TCP and websocket addresses, or skips the test
// when mosquitto is not installed.
func startMosquitto(t *testing.T) (string, string) {
	t.Helper()
	bin, err := exec.LookPath("mosquitto")
	if err != nil {
		for _, p := range []string{"/opt/homebrew/sbin/mosquitto", "/usr/sbin/mosquitto", "/usr/local/sbin/mosquitto"} {
			if _, serr := os.Stat(p); serr == nil {
				bin, err = p, nil
				break
			}
		}
	}
	if err != nil {
		t.Skip("mosquitto is not installed")
	}
	freeAddr := func() string {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer l.Close()
		return l.Addr().String()
	}
	port := func(a string) string { return a[strings.LastIndex(a, ":")+1:] }
	addr, wsAddr := freeAddr(), freeAddr()
	conf := filepath.Join(t.TempDir(), "mosquitto.conf")
	if err := os.WriteFile(conf, fmt.Appendf(nil, "allow_anonymous true\nlistener %s 127.0.0.1\nlistener %s 127.0.0.1\nprotocol websockets\n", port(addr), port(wsAddr)), 0600); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(bin, "-c", conf)
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
	for range 50 {
		if c, err := net.Dial("tcp", addr); err == nil {
			c.Close()
			return addr, wsAddr
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatal("mosquitto did not start")
	return "", ""
}

type sourceRecorder struct {
	mu  sync.Mutex
	got []Source
	ch  chan struct{}
}

func (r *sourceRecorder) HandleClaim(ctx context.Context, _, _ string, _ []byte) {
	r.mu.Lock()
	r.got = append(r.got, sourceOf(ctx))
	r.mu.Unlock()
	r.ch <- struct{}{}
}
func (r *sourceRecorder) HandleReading(context.Context, string, []byte) {}
func (r *sourceRecorder) HandlePollKey(context.Context, string, []byte) {}

// A rebroadcast connection speaks MQTT 5 and hands each message's source properties to the handlers.
func TestRebroadcastConnectionReadsSourceProperties(t *testing.T) {
	addr, wsAddr := startMosquitto(t)
	t.Run("tcp", func(t *testing.T) { testRebroadcastConnection(t, "mqtt://"+addr, addr) })
	t.Run("websocket", func(t *testing.T) { testRebroadcastConnection(t, "ws://"+wsAddr, addr) })
}

func testRebroadcastConnection(t *testing.T, workerURL, addr string) {
	rec := &sourceRecorder{ch: make(chan struct{}, 8)}
	w := &Worker{cfg: Config{BrokerName: "mqtt1", URL: workerURL, Rebroadcast: true},
		log: slog.New(slog.NewTextHandler(io.Discard, nil)), polling: rec}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); w.Start(ctx) }()
	defer func() { cancel(); <-done }()

	deadline := time.Now().Add(10 * time.Second)
	for !w.IsConnected() {
		if time.Now().After(deadline) {
			t.Fatal("worker never connected")
		}
		time.Sleep(50 * time.Millisecond)
	}

	u, _ := url.Parse("mqtt://" + addr)
	pub, err := autopaho.NewConnection(ctx, autopaho.ClientConfig{ServerUrls: []*url.URL{u}, KeepAlive: 30,
		ClientConfig: paho.ClientConfig{ClientID: "publisher"}})
	if err != nil {
		t.Fatal(err)
	}
	if err := pub.AwaitConnection(ctx); err != nil {
		t.Fatal(err)
	}
	topic := "meshcore/YOW/" + strings.Repeat("ab", 32) + "/polling"
	send := func(props paho.UserProperties) {
		t.Helper()
		p := &paho.Publish{Topic: topic, QoS: 1, Payload: []byte("{}")}
		if props != nil {
			p.Properties = &paho.PublishProperties{User: props}
		}
		if _, err := pub.Publish(ctx, p); err != nil {
			t.Fatal(err)
		}
		select {
		case <-rec.ch:
		case <-time.After(10 * time.Second):
			t.Fatal("message never reached the handler")
		}
	}
	send(paho.UserProperties{{Key: "source-broker", Value: "letsmesh"}, {Key: "source-host", Value: "mqtt-us-v1.letsmesh.net"}})
	send(nil)
	send(paho.UserProperties{{Key: "source-broker", Value: "Not Valid"}, {Key: "source-host", Value: "h.example"}})

	rec.mu.Lock()
	defer rec.mu.Unlock()
	want := []Source{{"letsmesh", "mqtt-us-v1.letsmesh.net"}, {}, {Host: "h.example"}}
	if len(rec.got) != len(want) {
		t.Fatalf("%+v", rec.got)
	}
	for i := range want {
		if rec.got[i] != want[i] {
			t.Errorf("message %d: %+v, want %+v", i, rec.got[i], want[i])
		}
	}
}
