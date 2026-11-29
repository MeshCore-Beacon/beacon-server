// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package ingest

import (
	"bytes"
	"context"
	"net"
	"net/url"
	"sync"
	"testing"
	"time"

	"github.com/eclipse/paho.golang/autopaho"
	"github.com/eclipse/paho.golang/packets"
)

// frameRecorder stands in for the websocket: every Write is one frame.
type frameRecorder struct {
	net.Conn
	frames [][]byte
}

func (r *frameRecorder) Write(p []byte) (int, error) {
	r.frames = append(r.frames, bytes.Clone(p))
	return len(p), nil
}

// The client writes a packet's header and body separately; each packet must still leave as one frame.
func TestPacketFrameConnSendsOneFramePerPacket(t *testing.T) {
	rec := &frameRecorder{}
	var conn net.Conn = &packetFrameConn{Conn: rec}
	if _, ok := conn.(sync.Locker); !ok {
		t.Fatal("the client only serialises a packet's writes on a conn that is a sync.Locker")
	}
	big := bytes.Repeat([]byte("x"), 20000) // a three-byte length field
	pkts := []*packets.ControlPacket{
		packets.NewControlPacket(packets.SUBSCRIBE),
		packets.NewControlPacket(packets.PINGREQ),
		packets.NewControlPacket(packets.PUBLISH),
	}
	pkts[0].Content.(*packets.Subscribe).PacketID = 1
	pkts[0].Content.(*packets.Subscribe).Subscriptions = []packets.SubOptions{{Topic: "meshcore/#", QoS: 1}}
	pkts[2].Content.(*packets.Publish).Topic = "t"
	pkts[2].Content.(*packets.Publish).Payload = big
	for _, p := range pkts {
		if _, err := p.WriteTo(conn); err != nil {
			t.Fatal(err)
		}
	}
	if len(rec.frames) != len(pkts) {
		t.Fatalf("%d frames for %d packets", len(rec.frames), len(pkts))
	}
	for i, p := range pkts {
		var want bytes.Buffer
		if _, err := p.WriteTo(&want); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(rec.frames[i], want.Bytes()) {
			t.Errorf("packet %d: frame is %d bytes, want %d", i, len(rec.frames[i]), want.Len())
		}
	}
}

func TestPacketFrameConnSplitsAndJoinsWrites(t *testing.T) {
	rec := &frameRecorder{}
	conn := &packetFrameConn{Conn: rec}
	ping := []byte{0xC0, 0x00}
	pub := append([]byte{0x30, 0x05, 0x00, 0x01, 't'}, "hi"...)
	// Two packets and the start of a third in one write, then the rest a byte at a time.
	first := append(append(bytes.Clone(ping), pub...), pub[:1]...)
	if n, err := conn.Write(first); err != nil || n != len(first) {
		t.Fatal(n, err)
	}
	for _, b := range pub[1:] {
		if _, err := conn.Write([]byte{b}); err != nil {
			t.Fatal(err)
		}
	}
	want := [][]byte{ping, pub, pub}
	if len(rec.frames) != len(want) {
		t.Fatalf("%d frames, want %d", len(rec.frames), len(want))
	}
	for i := range want {
		if !bytes.Equal(rec.frames[i], want[i]) {
			t.Errorf("frame %d: %x, want %x", i, rec.frames[i], want[i])
		}
	}
}

func TestMQTTPacketLen(t *testing.T) {
	for _, tc := range []struct {
		in   []byte
		want int
		bad  bool
	}{
		{nil, 0, false},
		{[]byte{0xC0}, 0, false},
		{[]byte{0xC0, 0x00}, 2, false},
		{[]byte{0x30, 0x7F}, 129, false},
		{[]byte{0x30, 0x80}, 0, false},
		{[]byte{0x30, 0x80, 0x01}, 3 + 128, false},
		{[]byte{0x30, 0xFF, 0xFF, 0xFF, 0x7F}, 5 + 268435455, false},
		{[]byte{0x30, 0xFF, 0xFF, 0xFF, 0xFF}, 0, true},
	} {
		got, err := mqttPacketLen(tc.in)
		if got != tc.want || (err != nil) != tc.bad {
			t.Errorf("%x: %d, %v; want %d, bad %v", tc.in, got, err, tc.want, tc.bad)
		}
	}
}

// A server that accepts the connection and never answers the upgrade must not hold the dial forever.
func TestDialMQTTWebsocketTimesOut(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			defer c.Close()
		}
	}()
	u, _ := url.Parse("ws://" + l.Addr().String())
	start := time.Now()
	conn, err := dialMQTTWebsocket(context.Background(), autopaho.ClientConfig{ConnectTimeout: 300 * time.Millisecond}, u)
	if err == nil {
		conn.Close()
		t.Fatal("dial succeeded against a server that never answers")
	}
	if took := time.Since(start); took > 5*time.Second {
		t.Fatalf("dial took %s", took)
	}
}
