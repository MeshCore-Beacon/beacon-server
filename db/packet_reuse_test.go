// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package db

import (
	"context"
	"errors"
	sqlc "github.com/MeshCore-Beacon/beacon-server/db/sqlc"
	mockdb "github.com/MeshCore-Beacon/beacon-server/db/sqlc/mock"
	"go.uber.org/mock/gomock"
	"testing"
)

func TestPacketReusesOnlyIdenticalPaths(t *testing.T) {
	q := mockdb.NewMockQuerier(gomock.NewController(t))
	obs := sqlc.ListObservationsForPacketRow{Iata: "YKF", PathBytes: []byte{0xaa, 0xbb}, HashSize: 1}
	other, wide, changed := obs, obs, obs
	other.Iata = "YVR"
	wide.HashSize = 2
	changed.PathBytes = []byte{0xcc}
	q.EXPECT().GetPacketByHash(gomock.Any(), gomock.Any()).Return(sqlc.GetPacketByHashRow{}, nil)
	q.EXPECT().ListObservationsForPacket(gomock.Any(), gomock.Any()).Return([]sqlc.ListObservationsForPacketRow{obs, obs, other, wide, changed, obs}, nil)
	q.EXPECT().ResolvePathHashesP1(gomock.Any(), sqlc.ResolvePathHashesP1Params{Iata: "YKF", Column2: [][]byte{{0xaa}, {0xbb}}}).Return([]sqlc.ResolvePathHashesP1Row{{Hash: []byte{0xaa}}}, nil)
	q.EXPECT().ResolvePathHashesP1(gomock.Any(), sqlc.ResolvePathHashesP1Params{Iata: "YVR", Column2: [][]byte{{0xaa}, {0xbb}}}).Return(nil, nil)
	q.EXPECT().ResolvePathHashesP2(gomock.Any(), sqlc.ResolvePathHashesP2Params{Iata: "YKF", Column2: [][]byte{{0xaa, 0xbb}}}).Return(nil, nil)
	q.EXPECT().ResolvePathHashesP1(gomock.Any(), sqlc.ResolvePathHashesP1Params{Iata: "YKF", Column2: [][]byte{{0xcc}}}).Return(nil, nil)
	p, err := (&Store{q: q}).GetPacket(context.Background(), []byte{1})
	if err != nil || len(p.Observations) != 6 {
		t.Fatal(err)
	}
	for i, want := range []string{"high", "high", "none", "none", "none", "high"} {
		if got := p.Observations[i].ResolvedPath; len(got) == 0 || got[0].Confidence != want {
			t.Fatalf("observation %d: %+v", i, got)
		}
	}
}
func TestPacketTraceRetriesFailureAndKeepsWireBytes(t *testing.T) {
	q := mockdb.NewMockQuerier(gomock.NewController(t))
	obs := sqlc.ListObservationsForPacketRow{Iata: "YKF", PathBytes: []byte{0x28}, HashSize: 1}
	later := obs
	later.PathBytes = []byte{0x28, 0xf4}
	q.EXPECT().GetPacketByHash(gomock.Any(), gomock.Any()).Return(sqlc.GetPacketByHashRow{PayloadType: 9, RawPayload: []byte{0x11, 0x22, 0x33, 0x44, 0, 0, 0, 0, 0, 0xa1, 0xb2, 0xc3}}, nil)
	q.EXPECT().ListObservationsForPacket(gomock.Any(), gomock.Any()).Return([]sqlc.ListObservationsForPacketRow{obs, obs, later}, nil)
	args := sqlc.ResolvePathHashesP1Params{Iata: "YKF", Column2: [][]byte{{0xa1}, {0xb2}, {0xc3}}}
	gomock.InOrder(q.EXPECT().ResolvePathHashesP1(gomock.Any(), args).Return(nil, errors.New("temporary")), q.EXPECT().ResolvePathHashesP1(gomock.Any(), args).Return(nil, nil))
	p, err := (&Store{q: q}).GetPacket(context.Background(), []byte{1})
	if err != nil || len(p.Observations) != 3 {
		t.Fatal(err)
	}
	for i, want := range []string{"28", "28", "28f4"} {
		o := p.Observations[i]
		if o.WirePathBytes == nil || *o.WirePathBytes != want || o.PathBytes == nil || *o.PathBytes != "a1b2c3" || len(o.ResolvedPath) != []int{0, 3, 3}[i] {
			t.Fatalf("observation %d: %+v", i, o)
		}
	}
}
