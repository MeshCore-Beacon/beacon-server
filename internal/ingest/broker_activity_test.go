// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package ingest

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"testing"

	"github.com/google/uuid"
)

func TestPacketActivity(t *testing.T) {
	rssi, snr := int16(-90), float32(4)
	for _, tc := range []struct {
		direction string
		rssi      *int16
		snr       *float32
		want      BrokerActivity
	}{
		{"rx", &rssi, &snr, BrokerSignal},
		{"rx", nil, &snr, BrokerSignal},
		{"rx", &rssi, nil, BrokerSignal},
		{"rx", nil, nil, BrokerReceived},
		{"", nil, nil, BrokerReceived}, // no direction is a received packet
		{"", &rssi, &snr, BrokerSignal},
		{"tx", nil, nil, BrokerPacket},
		{" TX ", &rssi, &snr, BrokerPacket},
	} {
		if got := packetActivity(tc.direction, tc.rssi, tc.snr); got != tc.want {
			t.Errorf("%q rssi %v snr %v: %d, want %d", tc.direction, tc.rssi != nil, tc.snr != nil, got, tc.want)
		}
	}
}

type brokerActivityDB struct {
	*stubDB
	got []BrokerActivity
}

func (s *brokerActivityDB) UpsertObserverBroker(_ context.Context, _ uuid.UUID, _ string, a BrokerActivity) error {
	s.got = append(s.got, a)
	return nil
}

// The broker's link is classed from the normalised signal, before the hearing is deduplicated.
func TestHandlePacketReportsBrokerActivity(t *testing.T) {
	w, base := newTestWorker()
	store := &brokerActivityDB{stubDB: base}
	w.db = store
	raw, err := buildAdvertPacket(t, false).ToBytes()
	if err != nil {
		t.Fatal(err)
	}
	for _, fields := range []map[string]any{
		{"direction": "rx", "SNR": "5.5", "RSSI": "-101"},
		{"direction": "rx"},
		{"direction": "rx", "SNR": 0, "RSSI": 0}, // how observers write "unknown"
		{"direction": "tx"},
	} {
		fields["raw"] = hex.EncodeToString(raw)
		env, err := json.Marshal(fields)
		if err != nil {
			t.Fatal(err)
		}
		w.handlePacket(context.Background(), "YOW", "0102", env)
	}
	want := []BrokerActivity{BrokerSignal, BrokerReceived, BrokerReceived, BrokerPacket}
	if len(store.got) != len(want) {
		t.Fatalf("activity = %v, want %v", store.got, want)
	}
	for i := range want {
		if store.got[i] != want[i] {
			t.Fatalf("activity = %v, want %v", store.got, want)
		}
	}
}
