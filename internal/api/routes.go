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

// ErrTooMuchTraffic means a crossing or reach analysis would have to read more than it may.
var ErrTooMuchTraffic = errors.New("too much traffic to read in one call; use fewer hours or fewer areas")

// CrossingQuery asks which repeaters carry flood traffic between two groups of areas.
type CrossingQuery struct {
	SideA []string
	SideB []string
	Hours int
}

// Crossings answers a CrossingQuery. A packet crosses when both sides heard it; its starting side
// is the side that heard it with the fewest hops. Every count is per packet.
type Crossings struct {
	SideA []string `json:"sideA"`
	SideB []string `json:"sideB"`
	Since int64    `json:"since"` // epoch ms
	Until int64    `json:"until"` // epoch ms

	CrossingPackets  int `json:"crossingPackets"`
	AToB             int `json:"aToB"`
	BToA             int `json:"bToA"`
	UnclearDirection int `json:"unclearDirection"` // both sides heard it at the same hop count
	PathsRead        int `json:"pathsRead"`        // paths recorded on the far side
	HopsRead         int `json:"hopsRead"`
	HopsMatched      int `json:"hopsMatched"` // hops whose hash names exactly one node
	// HopsMatchedShare is hopsMatched / hopsRead, 0-1.
	HopsMatchedShare            float64 `json:"hopsMatchedShare"`
	PacketsWithMatchedPaths     int     `json:"packetsWithMatchedPaths"`
	PacketsWithCrossingStepSeen int     `json:"packetsWithCrossingStepSeen"`

	// CrossingPoints are the first hops on the far side.
	CrossingPoints         []CrossingRepeater `json:"crossingPoints"`
	LastHopsBeforeCrossing []CrossingRepeater `json:"lastHopsBeforeCrossing"`
	Bridges                []CrossingBridge   `json:"bridges"`
	Repeaters              []CrossingRepeater `json:"repeaters"`
	// ShareOf names the count each list's share is a share of.
	ShareOf map[string]string `json:"shareOf"`
	Map     *CrossingMap      `json:"map,omitempty"`
	Notes   []string          `json:"notes"`
}

// CrossingPlace identifies a node on a crossing path.
type CrossingPlace struct {
	ID   uuid.UUID `json:"id"`
	Name string    `json:"name"`
	Lat  *float64  `json:"lat,omitempty"`
	Lon  *float64  `json:"lon,omitempty"`
	Type string    `json:"type,omitempty"` // companion, repeater, room_server or sensor
}

// CrossingRepeater is one node with the packets it was seen on.
type CrossingRepeater struct {
	CrossingPlace
	Role    string  `json:"role,omitempty"`
	Side    string  `json:"side,omitempty"` // A, B or unknown
	Packets int     `json:"packets"`
	Share   float64 `json:"share"` // 0-1, of the count shareOf names
}

// CrossingBridge is two matched hops in a row that step from the starting side to the far side.
type CrossingBridge struct {
	From    CrossingPlace `json:"from"`
	To      CrossingPlace `json:"to"`
	Km      *float64      `json:"km,omitempty"`
	Packets int           `json:"packets"`
	Share   float64       `json:"share"`
}

// CrossingMap is what a client needs to draw the paths: straight links between adjacent matched
// hops, not radio paths.
type CrossingMap struct {
	Nodes []CrossingMapNode `json:"nodes"`
	Links []CrossingMapLink `json:"links"`
}

// CrossingMapNode is a node on a drawn link.
type CrossingMapNode struct {
	ID        uuid.UUID `json:"id"`
	Name      string    `json:"name"`
	Lat       float64   `json:"lat"`
	Lon       float64   `json:"lon"`
	Side      string    `json:"side"`
	Packets   int       `json:"packets"`
	Crossings int       `json:"crossings"`       // packets it was the first far-side hop of
	Label     int       `json:"label,omitempty"` // 1-12, crossing points first
}

// CrossingMapLink joins two adjacent matched hops, both directions merged.
type CrossingMapLink struct {
	From     uuid.UUID `json:"from"`
	To       uuid.UUID `json:"to"`
	Packets  int       `json:"packets"`
	Crossing bool      `json:"crossing"`
}
