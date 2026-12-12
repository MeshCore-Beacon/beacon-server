// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package db

import (
	"context"
	"time"

	sqlc "github.com/MeshCore-Beacon/beacon-server/db/sqlc"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"
)

func (s *Store) TouchObservers(ctx context.Context, ids []uuid.UUID, seen []time.Time, counts []int32, iatas []string, iataAts []time.Time) error {
	return s.q.TouchObservers(ctx, sqlc.TouchObserversParams{
		Column1: ids,
		Column2: toTimestamptzs(seen),
		Column3: counts,
		Column4: iatas,
		Column5: nullableTimes(iataAts),
	})
}

func (s *Store) TouchObserverBrokers(ctx context.Context, ids []uuid.UUID, brokers []string, seen, packets, received, signal []time.Time) error {
	return s.q.TouchObserverBrokers(ctx, sqlc.TouchObserverBrokersParams{
		Column1: ids,
		Column2: brokers,
		Column3: toTimestamptzs(seen),
		Column4: nullableTimes(packets),
		Column5: nullableTimes(received),
		Column6: nullableTimes(signal),
	})
}

// TouchPackets bumps last_heard_at and merges brokers, one comma-joined entry per hash ("" for none), into each
// packet's set.
func (s *Store) TouchPackets(ctx context.Context, hashes [][]byte, heard []time.Time, brokers []string) error {
	return s.q.TouchPackets(ctx, sqlc.TouchPacketsParams{
		Column1: hashes,
		Column2: toTimestamptzs(heard),
		Column3: brokers,
	})
}

func toTimestamptzs(ts []time.Time) []pgtype.Timestamptz {
	out := make([]pgtype.Timestamptz, len(ts))
	for i, t := range ts {
		out[i] = pgtype.Timestamptz{Time: t, Valid: true}
	}
	return out
}

func nullableTimes(ts []time.Time) []pgtype.Timestamptz {
	out := make([]pgtype.Timestamptz, len(ts))
	for i, t := range ts {
		out[i] = pgtype.Timestamptz{Time: t, Valid: !t.IsZero()}
	}
	return out
}
