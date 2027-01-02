// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package db

import (
	"context"
	"encoding/hex"
	"strings"

	sqlc "github.com/MeshCore-Beacon/beacon-server/db/sqlc"
	"github.com/MeshCore-Beacon/beacon-server/internal/api"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"
)

// minKeyPrefix is the shortest hex string read as the start of a public key; shorter ones are far more often names.
const minKeyPrefix = 6

// FindEntities ranks the nodes and observers q.Text could mean; see the query for the order.
func (s *Store) FindEntities(ctx context.Context, q api.EntityQuery) (api.EntityMatches, error) {
	rows, err := s.q.FindEntities(ctx, findEntitiesParams(q))
	if err != nil {
		return api.EntityMatches{}, err
	}
	out := api.EntityMatches{HasMore: len(rows) > int(q.Limit)}
	if out.HasMore {
		rows = rows[:q.Limit]
	}
	out.Items = make([]api.EntityMatch, 0, len(rows))
	for _, r := range rows {
		m := api.EntityMatch{
			Kind: r.Kind, ID: r.ID, Name: r.Name, Type: r.ObserverType, PublicKey: hex.EncodeToString(r.PublicKey),
			IATAs: r.Iatas, LastSeen: r.LastSeen.Time.UnixMilli(), MatchType: api.EntityMatchTypes[r.Rank],
		}
		if r.Kind == api.EntityNode {
			m.Type = api.NodeTypeName(r.NodeType)
		}
		out.Items = append(out.Items, m)
	}
	return out, nil
}

// findEntitiesParams reads the text as every kind of identifier it could be.
func findEntitiesParams(q api.EntityQuery) sqlc.FindEntitiesParams {
	text := strings.Join(strings.Fields(q.Text), " ")
	p := sqlc.FindEntitiesParams{
		Nodes: q.Kind != api.EntityObserver, Observers: q.Kind != api.EntityNode,
		Iatas: q.IATAs, Name: text, RowLimit: q.Limit + 1,
	}
	if id, err := uuid.Parse(text); err == nil && len(text) == 36 {
		p.ID = pgtype.UUID{Bytes: id, Valid: true}
	}
	lower := strings.ToLower(text)
	if len(lower) >= minKeyPrefix && len(lower) <= 64 && strings.Trim(lower, "0123456789abcdef") == "" {
		p.KeyPrefix = lower
		if key, err := hex.DecodeString(lower); err == nil && len(key) == 32 {
			p.Pubkey = key
		}
	}
	return p
}
