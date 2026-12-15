// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package db

import (
	"testing"

	"github.com/MeshCore-Beacon/beacon-server/internal/api"
	"github.com/google/uuid"
)

func TestTallyCarrierPaths(t *testing.T) {
	a, b := uuid.UUID{15: 1}, uuid.UUID{15: 2}
	paths := []carrierPath{
		// Packet 1 was heard twice, over the same ridge relay.
		{packet: "p1", sender: a, size: 1, path: []byte{0x10, 0xbe, 0x95}},
		{packet: "p1", sender: a, size: 1, path: []byte{0x11, 0xbe, 0x95, 0x58}},
		{packet: "p2", sender: b, size: 2, path: []byte{0x20, 0x00, 0xbe, 0xef, 0x95, 0x6d}},
		{packet: "p3", sender: b, size: 1, path: []byte{0xbe}},
	}
	got := tallyCarrierPaths(paths)
	if got.packets != 3 || got.senders != 2 || got.medianHops != 3 {
		t.Fatalf("totals: %+v", got)
	}
	// be is on packets 1 and 3 (counted once each), beef on packet 2.
	if string(got.hashes[0].hash) != "\xbe" || got.hashes[0].packets != 2 {
		t.Errorf("busiest hash: %x %d", got.hashes[0].hash, got.hashes[0].packets)
	}
	for _, h := range got.hashes {
		if string(h.hash) == "\x95" && (h.packets != 1 || h.position < 0.6) {
			t.Errorf("hash 95: %+v", h)
		}
	}
	if empty := tallyCarrierPaths(nil); empty.packets != 0 || len(empty.hashes) != 0 {
		t.Errorf("empty: %+v", empty)
	}
}

func TestMatchCarriers(t *testing.T) {
	ridge, twin, town, far := uuid.UUID{15: 1}, uuid.UUID{15: 2}, uuid.UUID{15: 3}, uuid.UUID{15: 4}
	cands := []carrierCandidate{
		{node: api.AreaCarrierNode{ID: ridge, Name: "Ridge"}, prefix: []byte{0xbe, 0xef, 1, 2}, near: true},
		{node: api.AreaCarrierNode{ID: twin, Name: "Twin"}, prefix: []byte{0xbe, 0x01, 1, 2}, near: true},
		{node: api.AreaCarrierNode{ID: town, Name: "Town"}, prefix: []byte{0x95, 0x6d, 1, 2}, near: true},
		{node: api.AreaCarrierNode{ID: far, Name: "Far"}, prefix: []byte{0x95, 0x00, 1, 2}},
		{node: api.AreaCarrierNode{ID: uuid.UUID{15: 5}, Name: "A"}, prefix: []byte{0x33, 1, 1, 1}, near: true},
		{node: api.AreaCarrierNode{ID: uuid.UUID{15: 6}, Name: "B"}, prefix: []byte{0x33, 2, 2, 2}, near: true},
	}
	tally := carrierTally{packets: 10, hashes: []carrierHash{
		{hash: []byte{0xbe}, packets: 6, position: 0.4}, {hash: []byte{0xbe, 0xef}, packets: 2, position: 0.6},
		{hash: []byte{0x95}, packets: 5, position: 0.9}, {hash: []byte{0x33}, packets: 3, position: 0.2}, {hash: []byte{0x77}, packets: 1},
	}}
	got := matchCarriers(tally, cands, 10)
	if len(got) != 4 {
		t.Fatalf("carriers: %+v", got)
	}
	// The two-byte hash names Ridge outright, which settles the one-byte hash two relays share.
	top := got[0]
	if top.Node == nil || top.Node.ID != ridge || top.Packets != 8 || top.Share != 0.8 || top.Match != "exact" || len(top.Hashes) != 2 || top.PathPosition != 0.45 {
		t.Errorf("ridge: %+v", top)
	}
	// Only one relay with hash 95 is near the areas.
	if got[1].Node == nil || got[1].Node.ID != town || got[1].Match != "likely" {
		t.Errorf("town: %+v", got[1])
	}
	if got[2].Match != "ambiguous" || got[2].Node != nil || len(got[2].Candidates) != 2 {
		t.Errorf("shared hash: %+v", got[2])
	}
	if got[3].Match != "ambiguous" || len(got[3].Candidates) != 0 {
		t.Errorf("unknown hash: %+v", got[3])
	}
	if cut := matchCarriers(tally, cands, 2); len(cut) != 2 {
		t.Errorf("limit: %d", len(cut))
	}
}
