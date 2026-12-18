// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package ingest

import (
	"context"
	"encoding/hex"
	"errors"
	"testing"

	"github.com/MeshCore-Beacon/beacon-server/internal/api"
	"github.com/google/uuid"
	"github.com/meshcore-go/meshcore-go"
)

func TestCapabilityAlreadyRecorded(t *testing.T) {
	w, db := newTestWorker()
	id := uuid.New()
	for range 3 {
		w.runCapabilityDetection(context.Background(), 5, 2, []uuid.UUID{id, id})
	}
	if got := len(db.setCapabilityCalls); got != 1 {
		t.Fatalf("recorded the same capability %d times, want 1", got)
	}
	w.runCapabilityDetection(context.Background(), 9, 2, []uuid.UUID{id})
	w.runCapabilityDetection(context.Background(), 9, 2, []uuid.UUID{id})
	if got := len(db.setCapabilityCalls); got != 2 || !db.setCapabilityCalls[1].traces {
		t.Fatalf("trace capability was not recorded separately: %+v", db.setCapabilityCalls)
	}
}

type failingCapabilityDB struct {
	*stubDB
	fail bool
}

func (d *failingCapabilityDB) SetNodeCapability(ctx context.Context, id uuid.UUID, paths, traces bool) error {
	_ = d.stubDB.SetNodeCapability(ctx, id, paths, traces)
	if d.fail {
		return errors.New("write failed")
	}
	return nil
}

func TestCapabilityRetriesFailedWrite(t *testing.T) {
	w, base := newTestWorker()
	db := &failingCapabilityDB{stubDB: base, fail: true}
	w.db = db
	id := uuid.New()
	w.runCapabilityDetection(context.Background(), 5, 2, []uuid.UUID{id})
	db.fail = false
	w.runCapabilityDetection(context.Background(), 5, 2, []uuid.UUID{id})
	w.runCapabilityDetection(context.Background(), 5, 2, []uuid.UUID{id})
	if got := len(db.setCapabilityCalls); got != 2 {
		t.Fatalf("got %d writes, want the failed write and one successful retry", got)
	}
}

func TestCapabilityCacheEviction(t *testing.T) {
	w, db := newTestWorker()
	first := uuid.New()
	w.runCapabilityDetection(context.Background(), 5, 2, []uuid.UUID{first})
	for range capabilityCacheLimit {
		w.runCapabilityDetection(context.Background(), 5, 2, []uuid.UUID{uuid.New()})
	}
	if len(w.capabilities.nodes) > capabilityCacheLimit {
		t.Fatal("cache grew beyond limit")
	}
	before := len(db.setCapabilityCalls)
	w.runCapabilityDetection(context.Background(), 5, 2, []uuid.UUID{first})
	if len(db.setCapabilityCalls) != before+1 {
		t.Fatal("evicted capability was not recorded again")
	}
}

type capabilityPathDB struct{ *stubDB }

func (d *capabilityPathDB) ResolvePathHashes(_ context.Context, _ string, hashes [][]byte) (map[string][]api.ResolvedPathEntry, error) {
	out := make(map[string][]api.ResolvedPathEntry)
	for _, h := range hashes {
		key := hex.EncodeToString(h)
		out[key] = []api.ResolvedPathEntry{{NodeID: uuid.UUID{h[0]}}}
		if h[0] == 0xbb {
			out[key] = append(out[key], api.ResolvedPathEntry{NodeID: uuid.UUID{0xff}})
		}
	}
	return out, nil
}

func TestHearingCapabilities(t *testing.T) {
	for _, tc := range []struct {
		name    string
		flags   byte
		reached int
		want    int
	}{
		{"single byte", 0, 3, 0},
		{"requested only", 1, 0, 0},
		{"two bytes and one hop reached", 1, 1, 1},
		{"four bytes with ambiguous middle hop", 2, 3, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w, db := newTestWorker()
			w.db = &capabilityPathDB{db}
			trace := &meshcore.Trace{Tag: 7, Flags: tc.flags}
			for _, first := range []byte{0xaa, 0xbb, 0xcc} {
				hash := make([]byte, trace.PathHashSize())
				hash[0] = first
				trace.PathHashes = append(trace.PathHashes, hash...)
			}
			payload, err := trace.ToBytes()
			if err != nil {
				t.Fatal(err)
			}
			packet := &meshcore.Packet{Header: meshcore.MakeHeader(meshcore.RouteTypeDirect, meshcore.PayloadTypeTrace, 0),
				PathLength: uint8(tc.reached), Path: []byte{4, 8, 12}[:tc.reached], Payload: payload}
			w.handlePacket(context.Background(), "YKF", "0102", packetEnvelope(t, packet))
			if len(db.setCapabilityCalls) != tc.want {
				t.Fatalf("got %d trace writes, want %d", len(db.setCapabilityCalls), tc.want)
			}
			for i, call := range db.setCapabilityCalls {
				if !call.traces || call.paths || call.nodeID != (uuid.UUID{[]byte{0xaa, 0xcc}[i]}) {
					t.Errorf("unexpected trace capability %+v", call)
				}
			}
		})
	}
}

func TestAmbiguousPathCannotProveCapability(t *testing.T) {
	w, db := newTestWorker()
	w.db = &capabilityPathDB{db}
	packet := buildGrpTxtPacket(t, 0x1a, make([]byte, 16))
	packet.PathLength, packet.Path = 0x42, []byte{0xbb, 0, 0xcc, 0}
	w.handlePacket(context.Background(), "YKF", "0102", packetEnvelope(t, packet))
	if got := db.setCapabilityCalls; len(got) != 1 || !got[0].paths || got[0].traces || got[0].nodeID != (uuid.UUID{0xcc}) {
		t.Fatalf("only the unique hop proves path support, got %+v", got)
	}
}
