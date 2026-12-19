// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package db

import (
	"context"
	sqlc "github.com/MeshCore-Beacon/beacon-server/db/sqlc"
	mockdb "github.com/MeshCore-Beacon/beacon-server/db/sqlc/mock"
	"github.com/google/uuid"
	"go.uber.org/mock/gomock"
	"testing"
)

func TestTraceRouteCombinesRegionalEvidence(t *testing.T) {
	a := sqlc.ResolvePathHashesP1Row{Hash: []byte{0xaa}, NodeID: uuid.UUID{1}}
	b := sqlc.ResolvePathHashesP1Row{Hash: []byte{0xaa}, NodeID: uuid.UUID{2}}
	for _, tt := range []struct {
		name          string
		first, second []sqlc.ResolvePathHashesP1Row
		want          string
		count         int
	}{
		{"distinct", []sqlc.ResolvePathHashesP1Row{a}, []sqlc.ResolvePathHashesP1Row{b}, "ambiguous", 2},
		{"reversed", []sqlc.ResolvePathHashesP1Row{b}, []sqlc.ResolvePathHashesP1Row{a}, "ambiguous", 2},
		{"overlap", []sqlc.ResolvePathHashesP1Row{a, b}, []sqlc.ResolvePathHashesP1Row{a}, "ambiguous", 2},
		{"same", []sqlc.ResolvePathHashesP1Row{a}, []sqlc.ResolvePathHashesP1Row{a}, "high", 1},
		{"one", nil, []sqlc.ResolvePathHashesP1Row{a}, "high", 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			q := mockdb.NewMockQuerier(gomock.NewController(t))
			for region, rows := range map[string][]sqlc.ResolvePathHashesP1Row{"YKF": tt.first, "YVR": tt.second} {
				q.EXPECT().ResolvePathHashesP1(gomock.Any(), sqlc.ResolvePathHashesP1Params{Iata: region, Column2: [][]byte{{0xaa}, {0xbb}, {0xaa}}}).Return(rows, nil)
			}
			path := tracePayload{PathHashes: []string{"aa", "bb", "aa"}, SNRValues: []float32{-3, 0, 6}}
			got := (&Store{q: q}).resolveTraceRoute(context.Background(), &path, []string{"YKF", "YVR"})
			if len(got) != 3 || got[1].Confidence != "none" || len(got[1].Nodes) != 0 {
				t.Fatalf("unexpected route: %+v", got)
			}
			for _, i := range []int{0, 2} {
				h := got[i]
				if h.Confidence != tt.want || len(h.Nodes) != tt.count || h.SNR == nil || *h.SNR != path.SNRValues[i] {
					t.Fatalf("hop %d got %s with %d nodes, want %s with %d", i, h.Confidence, len(h.Nodes), tt.want, tt.count)
				}
				if tt.count == 2 && h.Nodes[0].ID == h.Nodes[1].ID {
					t.Fatal("duplicate identity")
				}
			}
		})
	}
}
func TestTraceRoutePreservesInvalidPosition(t *testing.T) {
	q := mockdb.NewMockQuerier(gomock.NewController(t))
	q.EXPECT().ResolvePathHashesP1(gomock.Any(), sqlc.ResolvePathHashesP1Params{Iata: "YKF", Column2: [][]byte{{0xaa}, {0xbb}}}).Return([]sqlc.ResolvePathHashesP1Row{{Hash: []byte{0xbb}, NodeID: uuid.UUID{2}}}, nil)
	path := tracePayload{PathHashes: []string{"aa", "unknown", "bb"}, SNRValues: []float32{0, 1, 2}}
	got := (&Store{q: q}).resolveTraceRoute(context.Background(), &path, []string{"YKF"})
	if len(got) != 3 || got[1].Confidence != "none" || got[2].Confidence != "high" || got[2].SNR == nil || *got[2].SNR != 2 {
		t.Fatalf("shifted route: %+v", got)
	}
}
