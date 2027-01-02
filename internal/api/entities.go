// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package api

import "github.com/google/uuid"

// Kinds of entity a lookup can return.
const (
	EntityNode     = "node"
	EntityObserver = "observer"
)

// EntityMatchTypes names how a match was made, best first; the index is the query's rank.
var EntityMatchTypes = [...]string{"id", "exact_name", "partial_name", "key_prefix"}

// EntityQuery asks which nodes and observers a piece of text could mean.
type EntityQuery struct {
	Text  string
	Kind  string   // EntityNode, EntityObserver or empty for both
	IATAs []string // nodes heard in, and observers registered in, any of these; empty for all
	Limit int32
}

// EntityMatch is one node or observer an identifier could mean.
type EntityMatch struct {
	Kind      string    `json:"kind" enums:"node,observer"`
	ID        uuid.UUID `json:"id"`
	Name      string    `json:"name,omitempty"`
	Type      string    `json:"type,omitempty"` // node type name, or the observer's software type
	PublicKey string    `json:"publicKey"`      // 64 lowercase hex
	IATAs     []string  `json:"iatas"`          // where a node was heard, or the one area an observer is registered in
	LastSeen  int64     `json:"lastSeen"`       // epoch ms
	// MatchType is id (UUID or whole public key), exact_name, partial_name or key_prefix.
	MatchType string `json:"matchType" enums:"id,exact_name,partial_name,key_prefix"`
}

// EntityMatches lists matches best first: every exact match comes before any partial one.
type EntityMatches struct {
	Items   []EntityMatch `json:"items"`
	HasMore bool          `json:"hasMore"`
}
