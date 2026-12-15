// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package advanced

import (
	"bytes"
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

// The cohort contains one packet per hash. Reduce its ordered hearings before
// moving to the next hash, rather than sorting every hop in the window.
type relaySet struct {
	seen                        map[uint32]int64
	receptions, timed, rejected int64
	ms                          float64
	depth                       int16
	repeated, legacy            bool
}

func (s *relaySet) add(path []byte, width, depth int16, ms pgtype.Float8, rejected pgtype.Bool) {
	s.receptions++
	s.depth = max(s.depth, depth)
	if ms.Valid {
		s.timed++
		s.ms += ms.Float64
	}
	if !rejected.Valid {
		s.legacy = true
	} else if rejected.Bool {
		s.rejected++
	}
	for len(path) > 0 {
		// A leading one keeps 01, 0001 and 000001 distinct.
		id := uint32(1)
		for _, v := range path[:width] {
			id = id<<8 | uint32(v)
		}
		path = path[width:]
		// A second sighting is a repeat only on the same branch.
		if s.seen[id] == s.receptions {
			s.repeated = true
		}
		s.seen[id] = s.receptions
	}
}

func (s *relaySet) row(hash []byte, site string, world int) []any {
	var rejected any = s.rejected
	if s.legacy {
		rejected = nil
	}
	var mean any
	if s.timed != 0 {
		mean = s.ms / float64(s.timed)
	}
	row := []any{hash, site, world, s.depth, len(s.seen) + 1, s.repeated, s.receptions, s.timed, rejected, mean}
	clear(s.seen)
	*s = relaySet{seen: s.seen}
	return row
}

func reduceRelays(ctx context.Context, tx pgx.Tx) error {
	_, err := tx.Exec(ctx, `CREATE TEMP TABLE relay_totals (
 hash bytea, region text, worldwide integer, hops smallint, tx bigint, repeated boolean,
 receptions bigint, timed bigint, rejected_airtime bigint, mean_ms double precision
 ) ON COMMIT DROP;
 DECLARE branches NO SCROLL CURSOR FOR
 SELECT hash,site,path,width,depth,ms,rejected_airtime
 FROM observations,bounds WHERE rt IN(0,1) AND validity='valid' AND (hours=24 OR pt=5)
 ORDER BY hash,site COLLATE "C"`)
	if err != nil {
		return err
	}
	local, world := relaySet{seen: make(map[uint32]int64)}, relaySet{seen: make(map[uint32]int64)}
	var hash []byte
	var site string
	batch := make([][]any, 0, 16384)
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		_, err := tx.CopyFrom(ctx, pgx.Identifier{"relay_totals"}, []string{"hash", "region", "worldwide", "hops", "tx", "repeated", "receptions", "timed", "rejected_airtime", "mean_ms"}, pgx.CopyFromRows(batch))
		clear(batch)
		batch = batch[:0]
		return err
	}
	// Close each FETCH before COPY on the same connection. The current packet
	// and site survive fetch boundaries, including an empty (unknown) site.
	for {
		rows, err := tx.Query(ctx, "FETCH FORWARD 16384 FROM branches", pgx.QueryResultFormats{pgx.BinaryFormatCode})
		if err != nil {
			return err
		}
		var h, path []byte
		var region string
		var width, depth int16
		var ms pgtype.Float8
		var rejected pgtype.Bool
		for rows.Next() {
			if err := rows.Scan(&h, &region, &path, &width, &depth, &ms, &rejected); err != nil {
				rows.Close()
				return err
			}
			if width < 1 || width > 3 || depth < 0 || depth > 63 || len(path) != int(width)*int(depth) || len(path) > 64 {
				rows.Close()
				return fmt.Errorf("inconsistent staged path dimensions")
			}
			changed := !bytes.Equal(hash, h)
			if local.receptions > 0 && (changed || site != region) {
				batch = append(batch, local.row(hash, site, 0))
			}
			if world.receptions > 0 && changed {
				batch = append(batch, world.row(hash, "", 1))
			}
			hash, site = h, region
			local.add(path, width, depth, ms, rejected)
			world.add(path, width, depth, ms, rejected)
		}
		if err := rows.Err(); err != nil {
			return err
		}
		if rows.CommandTag().RowsAffected() == 0 {
			break
		}
		if err := flush(); err != nil {
			return err
		}
	}
	if local.receptions > 0 {
		batch = append(batch, local.row(hash, site, 0), world.row(hash, "", 1))
	}
	if err := flush(); err != nil {
		return err
	}
	_, err = tx.Exec(ctx, "CLOSE branches; ANALYZE relay_totals")
	return err
}
