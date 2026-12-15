// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package ingest

import (
	"context"
	"crypto/rand"
	"errors"
	"net/url"
	"sync"
	"time"

	"github.com/eclipse/paho.golang/autopaho"
	"github.com/eclipse/paho.golang/paho"
)

// v5Message is a message from a rebroadcaster, with the source its properties named.
type v5Message struct {
	topic    string
	payload  []byte
	source   Source
	retained bool
}

func (m v5Message) Retained() bool  { return m.retained }
func (m v5Message) Topic() string   { return m.topic }
func (m v5Message) Payload() []byte { return m.payload }
func (m v5Message) Source() Source  { return m.source }

// v5State is whether the MQTT 5 connection is up and subscribed. Each connection gets a number, so a subscribe
// that finishes after its connection ended cannot mark the next one, or none, as up.
type v5State struct {
	mu   sync.Mutex
	conn uint64
	up   bool
}

// begin starts a new connection and returns its number.
func (s *v5State) begin() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.conn++
	s.up = false
	return s.conn
}

// subscribed marks the connection up if it is still the current one.
func (s *v5State) subscribed(conn uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.conn == conn {
		s.up = true
	}
}

// end closes whatever connection is current.
func (s *v5State) end() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.conn++
	s.up = false
}

func (s *v5State) isUp() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.up
}

// runV5 connects to a rebroadcaster with MQTT 5, the only version that carries its source properties, and blocks
// until ctx ends. A server that refuses MQTT 5 is logged and retried: falling back would silently lose the source
// of every message.
func (w *Worker) runV5(ctx context.Context, queue *messageQueue, reportDrops func()) {
	u, err := url.Parse(w.cfg.URL)
	if err != nil {
		w.log.Error("broker URL is not valid", "error", err)
		return
	}
	cfg := autopaho.ClientConfig{
		ServerUrls: []*url.URL{u},
		KeepAlive:  30,
		// Sessions are clean, as on the 3.1.1 connection: nothing is queued for us while we are away.
		CleanStartOnInitialConnection: true,
		SessionExpiryInterval:         0,
		ConnectTimeout:                15 * time.Second,
		ReconnectBackoff:              func(int) time.Duration { return 5 * time.Second },
		ConnectUsername:               w.cfg.Username,
		ConnectPassword:               []byte(w.cfg.Password),
		OnConnectionUp: func(cm *autopaho.ConnectionManager, _ *paho.Connack) {
			w.log.Info("connected", "protocol", "mqtt5")
			conn := w.v5.begin()
			// The handler must not block, and a subscribe waits for its answer.
			go func() {
				sctx, cancel := context.WithTimeout(ctx, 15*time.Second)
				defer cancel()
				if _, err := cm.Subscribe(sctx, &paho.Subscribe{Subscriptions: []paho.SubscribeOptions{{Topic: "meshcore/#", QoS: 1}}}); err != nil {
					w.log.Error("subscribe error", "error", err)
					return
				}
				w.v5.subscribed(conn)
			}()
		},
		OnConnectionDown: func() bool {
			w.v5.end()
			w.log.Warn("connection lost, will reconnect")
			return true
		},
		OnConnectError: func(err error) {
			w.v5.end()
			var refused *autopaho.ConnackError
			if errors.As(err, &refused) {
				w.log.Error("broker refused the MQTT 5 connection; MQTT_BROKER_n_REBROADCAST needs a broker that speaks MQTT 5", "reason_code", refused.ReasonCode, "error", err)
				return
			}
			w.log.Error("connect failed, will retry", "error", err)
		},
		ClientConfig: paho.ClientConfig{
			ClientID: rand.Text()[:23],
			OnPublishReceived: []func(paho.PublishReceived) (bool, error){
				func(pr paho.PublishReceived) (bool, error) {
					m := v5Message{topic: pr.Packet.Topic, payload: pr.Packet.Payload, retained: pr.Packet.Retain}
					if p := pr.Packet.Properties; p != nil && len(p.User) > 0 {
						m.source = w.sourceFrom(func(yield func(key, value string) bool) {
							for _, kv := range p.User {
								if !yield(kv.Key, kv.Value) {
									return
								}
							}
						})
					}
					queue.enqueue(m)
					return true, nil
				},
			},
			OnClientError: func(err error) { w.log.Warn("client error", "error", err) },
			OnServerDisconnect: func(d *paho.Disconnect) {
				w.log.Warn("broker closed the connection", "reason_code", d.ReasonCode)
			},
		},
	}
	if u.Scheme == "ws" || u.Scheme == "wss" {
		cfg.AttemptConnection = dialMQTTWebsocket
	}
	cm, err := autopaho.NewConnection(ctx, cfg)
	if err != nil {
		w.log.Error("MQTT 5 client could not start", "error", err)
		return
	}
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			reportDrops()
		case <-ctx.Done():
			w.v5.end()
			dctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			_ = cm.Disconnect(dctx)
			cancel()
			<-cm.Done()
			return
		}
	}
}
