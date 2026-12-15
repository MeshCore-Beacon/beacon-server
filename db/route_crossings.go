// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package db

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	sqlc "github.com/MeshCore-Beacon/beacon-server/db/sqlc"
	"github.com/MeshCore-Beacon/beacon-server/internal/api"
	"github.com/MeshCore-Beacon/beacon-server/internal/crossings"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"
)

const (
	crossingMaxPackets      = 2000   // newest crossing packets read
	crossingMaxObservations = 300000 // their reports on the two sides
	crossingMaxCandidates   = 50000
	// crossingFloor is the fewest packets a read is cut down to before it is refused.
	crossingFloor = 200
)

// readNewest reads the rows of the hashes (newest first). When they come to more than max rows it
// keeps the newest half and tries again, down to crossingFloor, and reports how many it kept.
func readNewest[T any](hashes [][]byte, max int, read func([][]byte) ([]T, error)) ([]T, int, error) {
	for {
		rows, err := read(hashes)
		if err != nil {
			return nil, 0, err
		}
		if len(rows) <= max {
			return rows, len(hashes), nil
		}
		if len(hashes) <= crossingFloor {
			return nil, 0, api.ErrTooMuchTraffic
		}
		hashes = hashes[:len(hashes)/2]
	}
}

// observerPlaces says where the observers sit and which of them move.
func (s *Store) observerPlaces(ctx context.Context, ids map[uuid.UUID]bool) (map[uuid.UUID]crossings.Observer, error) {
	out := map[uuid.UUID]crossings.Observer{}
	if len(ids) == 0 {
		return out, nil
	}
	list := make([]uuid.UUID, 0, len(ids))
	for id := range ids {
		list = append(list, id)
	}
	rows, err := s.q.ListObserverPlaces(ctx, list)
	if err != nil {
		return nil, err
	}
	for _, r := range rows {
		o := crossings.Observer{Mobile: r.Mobile}
		if r.DisplayName != nil {
			o.Name = *r.DisplayName
		}
		if r.Latitude != nil && r.Longitude != nil && crossings.Valid(*r.Latitude, *r.Longitude) {
			o.Pos, o.Located = crossings.Point{Lat: *r.Latitude, Lon: *r.Longitude}, true
		}
		out[r.ID] = o
	}
	return out, nil
}

func crossingNode(id uuid.UUID, name *string, nodeType int16, prefix []byte, lat, lon *float64) crossings.Node {
	n := crossings.Node{ID: id, Type: nodeType, Prefix: prefix}
	if name != nil {
		n.Name = *name
	}
	if lat != nil && lon != nil && crossings.Valid(*lat, *lon) {
		n.Pos, n.Located = crossings.Point{Lat: *lat, Lon: *lon}, true
	}
	return n
}

// crossingLooks is the windows, in hours and ending now, tried in turn for the newest crossing
// packets: 3 hours, then four times as far each time, ending at the whole window.
func crossingLooks(hours int) []int {
	var looks []int
	for h := 3; h < hours; h *= 4 {
		looks = append(looks, h)
	}
	return append(looks, hours)
}

// AnalyzeCrossings implements [api.Reader].
func (s *Store) AnalyzeCrossings(ctx context.Context, q api.CrossingQuery) (*api.Crossings, error) {
	started := time.Now()
	until := started.UTC().Truncate(time.Second)
	since := until.Add(-time.Duration(q.Hours) * time.Hour)
	in := crossings.Input{SideA: q.SideA, SideB: q.SideB, Since: since, Until: until}
	both := append(append([]string{}, q.SideA...), q.SideB...)

	// Only the newest packets are kept, and a busy pair of sides fills that in a few hours, so look
	// at the newest hours first and widen only when they hold too few. A short look counts a packet
	// only when both sides heard it inside it, which differs for a packet heard hours apart.
	var hashes [][]byte
	for _, h := range crossingLooks(q.Hours) {
		var err error
		hashes, err = s.q.ListCrossingPackets(ctx, sqlc.ListCrossingPacketsParams{Iatas: both, SideA: q.SideA, SideB: q.SideB,
			Since:   pgtype.Timestamptz{Time: until.Add(-time.Duration(h) * time.Hour), Valid: true},
			Until:   pgtype.Timestamptz{Time: until, Valid: true},
			MaxRows: crossingMaxPackets})
		if err != nil {
			return nil, err
		}
		if len(hashes) == crossingMaxPackets {
			break
		}
	}
	if len(hashes) == 0 {
		return crossings.Analyze(in), nil
	}
	packetsAt := time.Now()
	rows, kept, err := readNewest(hashes, crossingMaxObservations, func(h [][]byte) ([]sqlc.ListCrossingObservationsRow, error) {
		return s.q.ListCrossingObservations(ctx, sqlc.ListCrossingObservationsParams{Hashes: h, Iatas: both, MaxRows: crossingMaxObservations + 1})
	})
	if err != nil {
		return nil, err
	}
	switch {
	case kept < len(hashes):
		in.Notes = append(in.Notes, fmt.Sprintf("These packets were heard so widely that only the newest %d could be read.", kept))
	case len(hashes) == crossingMaxPackets:
		in.Notes = append(in.Notes, fmt.Sprintf("Only the newest %d crossing packets in the window were read. Use a shorter window for a full count.", crossingMaxPackets))
	}

	rowsAt := time.Now()
	observers := map[uuid.UUID]bool{}
	in.Rows = make([]crossings.Observation, len(rows))
	for i, r := range rows {
		in.Rows[i] = crossings.Observation{Packet: string(r.PacketHash), IATA: r.Iata, HashSize: int(r.HashSize), HopCount: int(r.HopCount), Path: r.PathBytes, Observer: r.ObserverID}
		observers[r.ObserverID] = true
	}
	if in.Observers, err = s.observerPlaces(ctx, observers); err != nil {
		return nil, err
	}
	found, err := s.q.ListAreaCandidates(ctx, sqlc.ListAreaCandidatesParams{Iatas: both, MaxRows: crossingMaxCandidates + 1})
	if err != nil {
		return nil, err
	}
	if len(found) > crossingMaxCandidates {
		return nil, api.ErrTooMuchTraffic
	}
	in.Nodes = make([]crossings.Node, len(found))
	for i, r := range found {
		in.Nodes[i] = crossingNode(r.ID, r.Name, r.NodeType, r.Prefix4, r.Latitude, r.Longitude)
	}
	placesAt := time.Now()
	out := crossings.Analyze(in)
	slog.InfoContext(ctx, "analysis: crossings", "component", "db", "hours", q.Hours, "areas", len(both),
		"packets", kept, "rows", len(rows), "nodes", len(found),
		"packets_ms", packetsAt.Sub(started).Milliseconds(), "rows_ms", rowsAt.Sub(packetsAt).Milliseconds(),
		"places_ms", placesAt.Sub(rowsAt).Milliseconds(), "analyze_ms", time.Since(placesAt).Milliseconds(),
		"total_ms", time.Since(started).Milliseconds())
	return out, nil
}
