// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package ingest

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/url"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/eclipse/paho.golang/autopaho"
)

// dialMQTTWebsocket opens the websocket for an MQTT 5 connection. The client library's own dialer sends one
// packet as several frames, which mosquitto 2.1 drops as malformed.
func dialMQTTWebsocket(ctx context.Context, cfg autopaho.ClientConfig, u *url.URL) (net.Conn, error) {
	opts := &websocket.DialOptions{Subprotocols: []string{"mqtt"}}
	if cfg.TlsCfg != nil {
		tr := http.DefaultTransport.(*http.Transport).Clone()
		tr.TLSClientConfig = cfg.TlsCfg
		opts.HTTPClient = &http.Client{Transport: tr}
	}
	// The library hands a custom dialer its long-lived context, so the connect timeout is applied here.
	timeout := cfg.ConnectTimeout
	if timeout <= 0 {
		timeout = 15 * time.Second
	}
	dctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	c, _, err := websocket.Dial(dctx, u.String(), opts)
	if err != nil {
		return nil, err
	}
	// The dial context only covers the dial; the connection lives until it is closed.
	return &packetFrameConn{Conn: websocket.NetConn(context.Background(), c, websocket.MessageBinary)}, nil
}

// packetFrameConn writes each MQTT packet as one websocket frame, however many writes it arrives in. The client
// takes the lock around a packet's writes, so packets never interleave.
type packetFrameConn struct {
	net.Conn
	sync.Mutex
	buf []byte
}

func (c *packetFrameConn) Write(p []byte) (int, error) {
	c.buf = append(c.buf, p...)
	for {
		n, err := mqttPacketLen(c.buf)
		if err != nil {
			c.buf = nil
			return 0, err
		}
		if n == 0 || len(c.buf) < n {
			return len(p), nil
		}
		if _, err := c.Conn.Write(c.buf[:n]); err != nil {
			c.buf = nil
			return 0, err
		}
		c.buf = c.buf[n:]
		if len(c.buf) == 0 {
			c.buf = nil
		}
	}
}

// mqttPacketLen is the full length of the MQTT packet b starts with, or 0 while its length field is incomplete.
func mqttPacketLen(b []byte) (int, error) {
	remaining, mult := 0, 1
	for i := 1; i < len(b); i++ {
		remaining += int(b[i]&0x7f) * mult
		if b[i]&0x80 == 0 {
			return 1 + i + remaining, nil
		}
		if i == 4 {
			return 0, errors.New("mqtt: packet length field is longer than four bytes")
		}
		mult *= 128
	}
	return 0, nil
}
