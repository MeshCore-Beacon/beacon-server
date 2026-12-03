// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package api

import (
	"errors"

	"github.com/google/uuid"
)

// ErrRouteSearchTooBroad means an endpoint hash matches too widely to search.
var ErrRouteSearchTooBroad = errors.New("hash matches too many areas; use a longer hash or fewer iatas")

// CrossRouteSearch finds routes from FromHash (resolved in FromIATAs) to ToHash
// (resolved in ToIATAs) that cross between two different IATAs. Empty lists mean every IATA.
type CrossRouteSearch struct {
	FromHash  string
	ToHash    string
	FromIATAs []string
	ToIATAs   []string
}

// RouteHop is a single resolved hop in a known route.
type RouteHop struct {
	NodeID    uuid.UUID     `json:"nodeId"`
	HashBytes string        `json:"hashBytes"`      // hex-encoded hash prefix
	Node      *ResolvedNode `json:"node,omitempty"` // populated when node details are available
}

// KnownRoute is a fully resolved path through the mesh where all hops
// have been confirmed as high confidence.
type KnownRoute struct {
	ID               int64      `json:"id"`
	PathKey          string     `json:"pathKey,omitempty"` // stable identity within this IATA; use for route evidence links
	IATA             string     `json:"iata"`
	HopCount         int32      `json:"hopCount"`
	Hops             []RouteHop `json:"hops"`
	FirstSeen        int64      `json:"firstSeen"` // epoch ms
	LastSeen         int64      `json:"lastSeen"`  // epoch ms
	ObservationCount int64      `json:"observationCount"`
}

// CrossIATAHop represents the boundary hop between two IATAs in a cross-IATA route.
type CrossIATAHop struct {
	FromNode ResolvedNode `json:"fromNode"` // last node in source IATA
	ToNode   ResolvedNode `json:"toNode"`   // first node in target IATA
	FromIATA string       `json:"fromIata"`
	ToIATA   string       `json:"toIata"`
	LastSeen int64        `json:"lastSeen"` // epoch ms
}

// CrossIATARoute is a route that crosses IATA boundaries.
type CrossIATARoute struct {
	SourceSegment []RouteHop   `json:"sourceSegment"` // route segment in source IATA
	CrossHop      CrossIATAHop `json:"crossHop"`      // the boundary hop
	TargetSegment []RouteHop   `json:"targetSegment"` // route segment in target IATA
	TotalHops     int          `json:"totalHops"`
}

// ErrAreaWithoutPosition means an area has no coordinates, so senders cannot be placed on its side.
var ErrAreaWithoutPosition = errors.New("an area has no position on record")

// AreaCarrierQuery asks which relays carried traffic from one set of areas to another.
type AreaCarrierQuery struct {
	FromIATAs []string
	ToIATAs   []string
	Hours     int
	Limit     int
}

// AreaCarriers answers an AreaCarrierQuery. It is built from flood adverts, whose senders are known:
// the ones sent on the "from" side and heard by observers on the "to" side.
type AreaCarriers struct {
	FromIATAs []string `json:"fromIatas"`
	ToIATAs   []string `json:"toIatas"`
	Hours     int      `json:"hours"`
	Packets   int      `json:"packets"` // adverts that made the crossing
	Senders   int      `json:"senders"`
	// MedianHops is the usual path length of those adverts when they were heard.
	MedianHops int `json:"medianHops"`
	// Truncated is set when only the newest packets or paths of the window were read.
	Truncated bool          `json:"truncated,omitempty"`
	Carriers  []AreaCarrier `json:"carriers"`
}

// AreaCarrier is one relay, or one path hash that could not be tied to a relay.
type AreaCarrier struct {
	Hashes  []string `json:"hashes"`  // hex path hashes counted for it
	Packets int      `json:"packets"` // crossing adverts with it on their path
	Share   float64  `json:"share"`   // of all crossing adverts, 0-1
	// Match is exact (one relay has the hash), likely (one relay near these areas has it, or a
	// longer hash on the same paths names it) or ambiguous (see Candidates).
	Match      string            `json:"match"`
	Node       *AreaCarrierNode  `json:"node,omitempty"`
	Candidates []AreaCarrierNode `json:"candidates,omitempty"`
	// PathPosition is where it usually sits on the path: 0 next to the sender, 1 next to the observer.
	PathPosition float64 `json:"pathPosition"`
}

// AreaCarrierNode identifies a relay.
type AreaCarrierNode struct {
	ID        uuid.UUID `json:"id"`
	Name      string    `json:"name"`
	Latitude  *float64  `json:"latitude,omitempty"`
	Longitude *float64  `json:"longitude,omitempty"`
}
