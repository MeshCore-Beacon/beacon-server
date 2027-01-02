// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package api

import (
	"errors"
	"strings"

	"github.com/google/uuid"
	"github.com/meshcore-go/meshcore-go"
)

// NodeNeighbor represents a neighboring node relationship observed in a given IATA.
type NodeNeighbor struct {
	ID               uuid.UUID `json:"id"`
	Name             *string   `json:"name,omitempty"`
	PublicKey        string    `json:"publicKey"`
	NodeType         int16     `json:"nodeType"`
	NodeTypeName     string    `json:"nodeTypeName"`
	Latitude         *float64  `json:"lat,omitempty"`
	Longitude        *float64  `json:"lng,omitempty"`
	IATA             string    `json:"iata"`
	ObservationCount int64     `json:"observationCount"`
	FirstSeen        int64     `json:"firstSeen"` // epoch ms
	LastSeen         int64     `json:"lastSeen"`  // epoch ms
	SNR              *float32  `json:"snr,omitempty"`
}

// NodeActivityPoint is one hour of hearings of a node's packets; an average is null without samples.
type NodeActivityPoint struct {
	T            int64    `json:"t"` // hour start, epoch ms
	Observations int64    `json:"observations"`
	SNRAvg       *float64 `json:"snrAvg"`
	RSSIAvg      *float64 `json:"rssiAvg"`
	HopAvg       *float64 `json:"hopAvg"`
}

// NodeActivitySummary covers the whole window: each average is its sum over its samples.
type NodeActivitySummary struct {
	Observations int64    `json:"observations"`
	SNRAvg       *float64 `json:"snrAvg"`
	RSSIAvg      *float64 `json:"rssiAvg"`
	HopAvg       *float64 `json:"hopAvg"`
	// Exact windows only. DistinctPackets is how many different packets the hearings were of, left out when raw
	// rows for part of the window are gone; LastHeardAt is the newest hearing still stored in it, epoch ms.
	DistinctPackets *int64 `json:"distinctPackets,omitempty"`
	LastHeardAt     *int64 `json:"lastHeardAt,omitempty"`
}

// NodeActivityLatest is the node's most recently heard packet.
type NodeActivityLatest struct {
	PacketHash string `json:"packetHash"` // hex
	HeardAt    int64  `json:"heardAt"`    // epoch ms
}

// NodeActivity is the hourly heard-activity of the packets a node originated.
type NodeActivity struct {
	WindowStart int64 `json:"windowStart"` // inclusive, epoch ms, on the hour unless the window is exact
	WindowEnd   int64 `json:"windowEnd"`   // exclusive, epoch ms; the last hour is still filling
	GeneratedAt int64 `json:"generatedAt"`
	// RequestedStart is set when an exact window was asked for and windowStart had to be later: the raw rows
	// between them are gone, so what was heard then is unknown. Epoch ms.
	RequestedStart *int64 `json:"requestedStart,omitempty"`
	// Hours before rolledUntil come from rollups and from rawFrom on from raw rows; when rawFrom is later, the
	// hours between are uncovered, not quiet.
	RolledUntil *int64 `json:"rolledUntil,omitempty"` // end of the newest complete rollup hour, epoch ms
	RawFrom     *int64 `json:"rawFrom,omitempty"`     // start of the raw tail, epoch ms

	Range   string              `json:"range"`
	Summary NodeActivitySummary `json:"summary"`
	Points  []NodeActivityPoint `json:"points"` // ascending, only hours with observations
	Latest  *NodeActivityLatest `json:"latest"`
}

// NodeIATA represents a single IATA code and the last time the node was heard there.
type NodeIATA struct {
	IATA      string `json:"iata"`
	LastHeard int64  `json:"lastHeard"` // epoch ms
}

// NodePage adds the exact cursor while keeping the numeric one for older clients.
type NodePage struct {
	Page[NodeSummary]
	NextPageCursor *string `json:"nextPageCursor,omitempty"`
	// Sort and Order name the order the items are in ("lastSeen" "desc" unless a sort was asked
	// for), so a client can tell this server sorted; older servers leave them out.
	Sort  string `json:"sort,omitempty" enums:"lastSeen,name,type,neighbors"`
	Order string `json:"order,omitempty" enums:"asc,desc"`
}

// Node list orders besides the default, last seen newest first.
const (
	NodeSortName      = "name"
	NodeSortType      = "type"
	NodeSortNeighbors = "neighbors"
	// NodeSortLastSeen reaches the sorted list only oldest first; newest first is the default list.
	NodeSortLastSeen = "lastSeen"
)

// NodeSort orders a node list by name, type, neighbour count or last seen.
type NodeSort struct {
	By         string
	Descending bool
}

// ValidNodeSort reports whether by is a NodeSort order.
func ValidNodeSort(by string) bool {
	return by == NodeSortName || by == NodeSortType || by == NodeSortNeighbors || by == NodeSortLastSeen
}

// NodeSummary is the minimal node representation used in list responses.
type NodeSummary struct {
	ID                 uuid.UUID   `json:"id"`
	PublicKey          string      `json:"publicKey"` // hex-encoded Ed25519 public key
	NodeType           int16       `json:"nodeType"`  // 1=companion, 2=repeater, 3=room_server, 4=sensor
	NodeTypeName       string      `json:"nodeTypeName"`
	Name               *string     `json:"name,omitempty"`
	IsObserver         bool        `json:"isObserver"`             // true if this node is also a known observer
	IsPoller           bool        `json:"isPoller"`               // true if this node is an observer that polls: one with a claim, this server's own or foreign, or a local poller
	IsForeignPoller    bool        `json:"isForeignPoller"`        // true if that claim is foreign: the observer polls but follows another server, or none
	IsLocalPoller      bool        `json:"isLocalPoller"`          // true if the observer sent readings in the last day and no claim, as the firmware's local mode does
	ObserverID         *uuid.UUID  `json:"observerId,omitempty"`   // UUID of the associated observer row, if any
	Latitude           *float64    `json:"lat,omitempty"`          // decimal degrees, from advert AppData
	Longitude          *float64    `json:"lng,omitempty"`          // decimal degrees, from advert AppData
	Radio              *string     `json:"radio,omitempty"`        // shorthand: "freqMhz,bwKhz,sf" e.g. "910.525,62.5,7"
	IATAs              []NodeIATA  `json:"iatas"`                  // IATAs where this node has been heard, with last heard timestamps
	DefaultScope       *string     `json:"defaultScope,omitempty"` // most recently matched transport scope name e.g. "#bc"
	KnownNeighborCount int64       `json:"knownNeighborCount"`
	NeighborIDs        []uuid.UUID `json:"neighborIds,omitempty"` // only populated when the list request opts in; see ?neighbors=true
	LastSeen           int64       `json:"lastSeen"`              // epoch ms
	// Stale is true when the node hasn't been seen (last_seen) within the configured
	// staleness window (default 24h; internal/config.ResolvedConfig.NodeStaleThreshold).
	// Applies to every node type, unlike ClockDriftSeconds/ClockOutOfSync on Node, which
	// are repeater/room-server only.
	Stale bool `json:"stale"`
	// PossiblyForeign compares a repeater's stored position with this server's
	// configured IATA border union. Omitted when disabled, unknown, or not repeater.
	PossiblyForeign *bool `json:"possiblyForeign,omitempty"`
}

// Node is the full node representation including firmware capability flags,
// location source, and timing metadata.
type Node struct {
	NodeSummary
	LocationSource          *string        `json:"locationSource,omitempty"`     // "advert" or "manual"
	LastAdvertAt            *int64         `json:"lastAdvertAt,omitempty"`       // epoch ms, nil if no advert received
	SupportsMultibytePaths  bool           `json:"supportsMultibytePaths"`       // firmware >= 1.14.0; detected via path hash size
	SupportsMultibyteTraces bool           `json:"supportsMultibyteTraces"`      // firmware >= 1.11.0; detected via trace hash size
	MinFirmwareVersion      *string        `json:"minFirmwareVersion,omitempty"` // derived from capability flags
	FirstSeen               int64          `json:"firstSeen"`                    // epoch ms
	Metadata                any            `json:"metadata,omitempty"`           // raw JSONB metadata
	Neighbors               []NodeNeighbor `json:"neighbors"`
	// Clock drift, repeaters/room servers only (nodeType 2/3); omitted entirely for other
	// node types or when no qualifying advert has been measured yet. Device minus server
	// time, in seconds, from the advert's self-reported timestamp: +ve = device ahead.
	// clockCheckedAt is the server receive time of the advert this was measured from (same
	// moment as lastAdvertAt). clockOutOfSync is |clockDriftSeconds| exceeding a configured
	// threshold (default 5m) -- see internal/config.ResolvedConfig.ClockDriftThreshold.
	ClockDriftSeconds *int   `json:"clockDriftSeconds,omitempty"`
	ClockOutOfSync    *bool  `json:"clockOutOfSync,omitempty"`
	ClockCheckedAt    *int64 `json:"clockCheckedAt,omitempty"`
	// MeshMapper is what MeshMapper's repeater list says about this key; omitted when
	// the import is off or MeshMapper doesn't list it.
	MeshMapper *MeshMapperRepeater `json:"meshmapper,omitempty"`
}

// MeshMapperRepeater is imported from MeshMapper's get_repeaters.php. Times are epoch ms.
// Text fields are admin-entered free text: escape before rendering.
type MeshMapperRepeater struct {
	IATA            string                  `json:"iata,omitempty"` // region of its latest advert, per MeshMapper
	FetchedAt       int64                   `json:"fetchedAt"`      // when Beacon last fetched this list
	Site            MeshMapperSite          `json:"site"`
	Carpeater       bool                    `json:"carpeater"` // mobile repeater: its position moves
	Admins          []string                `json:"admins"`
	Scopes          []MeshMapperScope       `json:"scopes"`
	ScopesCheckedAt *int64                  `json:"scopesCheckedAt,omitempty"` // set (with empty scopes) when it answered with none
	DefaultScope    *MeshMapperDefaultScope `json:"defaultScope,omitempty"`
	// Range is how far away the repeater was measured hearing mobiles; omitted when MeshMapper has no data for it.
	Range *MeshMapperRange `json:"range,omitempty"`
}

// MeshMapperRange is a repeater's measured hearing range, from wardriving samples.
type MeshMapperRange struct {
	ComputedAt *int64 `json:"computedAt,omitempty"` // epoch ms
	// Disc is from zero-hop discovery pings: a mobile at a known position that the repeater answered directly.
	Disc *MeshMapperRangeStats `json:"disc,omitempty"`
	// FirstHop is from wardriving pings whose first hop was this repeater.
	FirstHop *MeshMapperRangeStats `json:"firstHop,omitempty"`
}

// MeshMapperRangeStats summarises the distance from the repeater to the mobile over n samples.
type MeshMapperRangeStats struct {
	N      int64   `json:"n" example:"412"`
	Newest *int64  `json:"newest,omitempty"` // epoch ms of the newest sample
	P50Km  float64 `json:"p50Km" example:"3.7"`
	P80Km  float64 `json:"p80Km" example:"9.2"`
	P95Km  float64 `json:"p95Km" example:"21.4"`
	MaxKm  float64 `json:"maxKm" example:"55"`
	// BySNR splits the samples by the signal the repeater measured; discovery pings only.
	BySNR *MeshMapperRangeBySNR `json:"bySnr,omitempty"`
}

// MeshMapperRangeBySNR holds the bands MeshMapper had enough samples for.
type MeshMapperRangeBySNR struct {
	Strong *MeshMapperRangeBand `json:"strong,omitempty"`
	Medium *MeshMapperRangeBand `json:"medium,omitempty"`
	Weak   *MeshMapperRangeBand `json:"weak,omitempty"`
}

// MeshMapperRangeBand is the distance for one signal band.
type MeshMapperRangeBand struct {
	N     int64   `json:"n" example:"120"`
	P50Km float64 `json:"p50Km" example:"1.1"`
	P80Km float64 `json:"p80Km" example:"2.4"`
}

// MeshMapperSite holds admin-entered site details; each field is omitted when unset.
type MeshMapperSite struct {
	Power       *string  `json:"power,omitempty"`
	Hardware    *string  `json:"hardware,omitempty"`
	Antenna     *string  `json:"antenna,omitempty"`
	HeightM     *float64 `json:"heightM,omitempty"`     // antenna above ground
	HeightASLM  *float64 `json:"heightAslM,omitempty"`  // antenna above mean sea level
	PowerSource *string  `json:"powerSource,omitempty"` // mains, solar, battery or poe
	Notes       *string  `json:"notes,omitempty"`
}

// MeshMapperScope is one scope the repeater was confirmed carrying, and how.
type MeshMapperScope struct {
	Scope           string  `json:"scope"`
	ObservedAt      *int64  `json:"observedAt,omitempty"` // seen forwarding scoped traffic
	ObservedPackets *int64  `json:"observedPackets,omitempty"`
	Proof           *string `json:"proof,omitempty"`      // multibyte or floor
	ReportedAt      *int64  `json:"reportedAt,omitempty"` // an observer asked it
	UploadedAt      *int64  `json:"uploadedAt,omitempty"` // a wardriver's app asked it
}

// MeshMapperDefaultScope is the scope the repeater puts on its own adverts.
type MeshMapperDefaultScope struct {
	Name      *string `json:"name,omitempty"`
	State     string  `json:"state"` // named, unknown (set but not nameable yet) or none
	UpdatedAt *int64  `json:"updatedAt,omitempty"`
	Source    *string `json:"source,omitempty"` // advert or reported
}

// NodeTypeName returns a human-readable name for a node type integer.
// NOTE: truncation is fine here until there are at least over 200 types of node
func NodeTypeName(t int16) string {
	switch byte(t) {
	case meshcore.AdvertTypeChat:
		return "companion"
	case meshcore.AdvertTypeRepeater:
		return "repeater"
	case meshcore.AdvertTypeRoom:
		return "room_server"
	case meshcore.AdvertTypeSensor:
		return "sensor"
	default:
		return "unknown"
	}
}

// NodeTypeFromString returns the integer node type for a given name.
// Returns 0 (no filter) if the string is empty or unrecognized.
func NodeTypeFromString(s string) int16 {
	switch strings.ToLower(s) {
	case "companion", "chat":
		return int16(meshcore.AdvertTypeChat)
	case "repeater":
		return int16(meshcore.AdvertTypeRepeater)
	case "room_server", "roomserver", "room-server", "room":
		return int16(meshcore.AdvertTypeRoom)
	case "sensor":
		return int16(meshcore.AdvertTypeSensor)
	default:
		return 0
	}
}

// ErrNodeWithoutPosition means a node has no usable coordinates.
var ErrNodeWithoutPosition = errors.New("the node has no position on record")

// NodeReachQuery asks where packets that started through a repeater were heard.
type NodeReachQuery struct {
	NodeID  uuid.UUID
	Hours   int
	MaxHops int // 0 means no limit
}

// NodeReach answers a NodeReachQuery from flood packets whose first hop is the node.
type NodeReach struct {
	Node  CrossingPlace `json:"node"`
	Since int64         `json:"since"` // epoch ms
	Until int64         `json:"until"` // epoch ms
	// MaxHops echoes the limit asked for; absent when there was none.
	MaxHops int `json:"maxHops,omitempty"`
	// HashSizesUsed are the path hash sizes (bytes) at which no other nearby relay shares the
	// node's hash. Paths at other sizes are not counted.
	HashSizesUsed []int `json:"hashSizesUsed"`
	Packets       int   `json:"packets"`
	Hearings      int   `json:"hearings"` // observer reports of those packets
	// FarthestKm is the distance to the farthest placed observer that heard one.
	FarthestKm   *float64             `json:"farthestKm,omitempty"`
	HopHistogram []NodeReachHops      `json:"hopHistogram"`
	Areas        []NodeReachArea      `json:"areas"`
	Directions   []NodeReachDirection `json:"directions"`
	// Observers are the placed observers that heard one, farthest first, at most 100.
	Observers []NodeReachObserver `json:"observers,omitempty"`
	Notes     []string            `json:"notes"`
}

// NodeReachHops counts what was heard at one hop count.
type NodeReachHops struct {
	Hops     int `json:"hops"`
	Packets  int `json:"packets"`
	Hearings int `json:"hearings"`
}

// NodeReachArea is one area that heard the node's packets.
type NodeReachArea struct {
	IATA       string   `json:"iata"`
	Packets    int      `json:"packets"`
	MinHops    int      `json:"minHops"`
	MedianHops int      `json:"medianHops"`
	Km         *float64 `json:"km,omitempty"` // to where the area's observers are
}

// NodeReachDirection is the farthest placed observer in one compass direction.
type NodeReachDirection struct {
	Direction string            `json:"direction"` // N, NE, E, SE, S, SW, W or NW
	Observer  NodeReachObserver `json:"observer"`
}

// NodeReachObserver is one placed observer that heard the node's packets.
type NodeReachObserver struct {
	ID      uuid.UUID `json:"id"`
	Name    string    `json:"name"`
	IATA    string    `json:"iata"`
	Lat     float64   `json:"lat"`
	Lon     float64   `json:"lon"`
	Km      float64   `json:"km"`
	MinHops int       `json:"minHops"`
	Packets int       `json:"packets"`
}
