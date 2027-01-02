// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

// Package api defines the response types and read interface for the Beacon REST API.
package api

import (
	"context"
	"encoding/json"
	"time"

	"github.com/google/uuid"
)

// Page is a generic paginated response envelope used by all list endpoints
// that support cursor-based pagination. NextCursor is the ID of the last item
// returned and should be passed as the cursor param in the next request.
// HasMore is true when additional results exist beyond the current page.
type Page[T any] struct {
	Items      []T    `json:"items"`
	NextCursor *int64 `json:"nextCursor,omitempty"`
	HasMore    bool   `json:"hasMore"`
}

type Reader interface {
	ListObserverDirectory(context.Context, ObserverDirectoryQuery) (*ObserverDirectory, error)
	// GetRouteEvidence returns the full saved route and exact-prefix retained ordinary reports.
	GetRouteEvidence(ctx context.Context, iata, pathKey string, query RouteEvidenceQuery) (*RouteEvidence, error)
	// ListObserverBrokerNames returns the brokers any observer was seen on in the last 30 days, by name.
	ListObserverBrokerNames(ctx context.Context) ([]string, error)

	// ListIATAs returns all known IATA codes with display name and coordinates.
	// IATAs are auto-created on first packet arrival from that location.
	ListIATAs(ctx context.Context) ([]IATA, error)

	// GetIATA returns a single IATA code by its 3-letter identifier.
	// Returns nil, error if the IATA code is not found.
	GetIATA(ctx context.Context, iata string) (*IATA, error)

	// GetIATABorder returns the raw GeoJSON Feature JSON for the given IATA's border. Returns
	// nil (no error) if the IATA exists but has no border configured -- the client renders
	// that as "nothing to draw", not an error. Returns an error if the IATA itself is unknown.
	GetIATABorder(ctx context.Context, iata string) (json.RawMessage, error)

	// ListRegions returns every region with its detail and member IATAs, ordered by display_order
	// then name.
	ListRegions(ctx context.Context) ([]Region, error)

	// GetRegion returns full detail for a single region including its associated IATA codes.
	// Returns nil, pgx.ErrNoRows if the region is not found.
	GetRegion(ctx context.Context, regionID int32) (*Region, error)

	// GetRegionBySlug returns full detail for a single region by its URL-safe slug.
	// Returns nil, pgx.ErrNoRows if the region is not found.
	GetRegionBySlug(ctx context.Context, slug string) (*Region, error)

	// ListChannels returns a paginated list of channels ordered by last seen.
	// Includes both hashtag-derived and explicit key channels.
	// Pass nil hash to skip hash filtering. Pass empty iatas to return all channels;
	// IATAs must be uppercase. Nil keyKnown skips the decryption-key filter.
	// cursor is last_seen epoch ms of the last item; pass 0 to start from the beginning.
	// pageCursor is the precise timestamp/ID boundary; nil preserves the legacy numeric cursor.
	// When non-nil, pageCursor takes precedence over cursor.
	ListChannels(ctx context.Context, limit int32, hash []byte, iatas []string, keyKnown *bool, cursor int64, pageCursor *ChannelCursor) (ChannelPage, error)

	// GetChannel returns full detail for a single channel by its integer ID.
	// Returns nil, pgx.ErrNoRows if the channel is not found.
	GetChannel(ctx context.Context, channelID int32) (*Channel, error)

	// ListChannelMessages returns paginated messages for a channel identified by its integer ID.
	// Used by the /channels/{id}/messages endpoint.
	// Pass a zero time.Time for since to return all messages up to limit.
	// Pass empty string iata to return messages from all IATAs.
	// Pass cursor=0 to start from the beginning.
	ListChannelMessages(ctx context.Context, channelID *int32, since time.Time, limit int32, iatas []string, scope string, cursor int64) (Page[ChannelMessage], error)

	// ListChannelMessagesByHash returns paginated messages for all channels matching the given hash.
	// Used by the /messages?hash= endpoint. May return messages from multiple channels
	// if the hash collides across different keys.
	// Pass a zero time.Time for since to return all messages up to limit.
	// Pass empty string iata to return messages from all IATAs.
	// Pass cursor=0 to start from the beginning.
	ListChannelMessagesByHash(ctx context.Context, hash []byte, since time.Time, limit int32, iatas []string, scope string, cursor int64) (Page[ChannelMessage], error)

	// ListMessagesAfterID returns channel messages after the given message ID,
	// ordered oldest first. Used for WS reconnect backfill.
	ListMessagesAfterID(ctx context.Context, afterID int64, iatas []string, scope string, limit int32) ([]ChannelMessage, error)

	// ListObservers returns a paginated list of observers with optional filters.
	// All filter params are optional — pass empty string or nil to skip a filter.
	// status is "online" or "offline" derived from last_status_at recency.
	// cursor is last_seen epoch ms of the last observer; pass 0 to start from the beginning.
	// pageCursor wins over cursor.
	ListObservers(ctx context.Context, iatas []string, observerType, broker, status, name, scope string, cursor int64, pageCursor *ObserverCursor, limit int32) (ObserverPage, error)

	// GetObserver returns full detail for a single observer by UUID.
	// Returns nil, pgx.ErrNoRows if the observer is not found.
	GetObserver(ctx context.Context, observerID uuid.UUID) (*Observer, error)

	// GetObserverTelemetry returns telemetry points for an observer within the given time range.
	// since and until define the window; pass zero times to use defaults (last 24h).
	GetObserverTelemetry(ctx context.Context, observerID uuid.UUID, since, until time.Time, afterID int64) (*ObserverTelemetry, error)

	// GetObserverTelemetryBucketed returns telemetry points for an observer bucketed into N-hour intervals.
	GetObserverTelemetryBucketed(ctx context.Context, observerID uuid.UUID, since, until time.Time, bucketHours int32) ([]ObserverTelemetryPoint, error)

	// GetNodeReadings returns a node's repeater readings in [since, until) ascending (until open when zero), led by the
	// newest status reading before since as a counter baseline. Untrusted readings are left out unless includeUntrusted,
	// and counted. polled reports whether the node has any reading at all. Returns pgx.ErrNoRows for an unknown node.
	GetNodeReadings(ctx context.Context, nodeID uuid.UUID, since, until time.Time, includeUntrusted bool) (readings []NodeReading, polled bool, untrusted int, err error)

	// GetNodePolling returns who polls a node and its newest trusted reading. Returns pgx.ErrNoRows for an unknown node.
	GetNodePolling(ctx context.Context, nodeID uuid.UUID) (*NodePolling, error)

	// GetNodePoller returns the node's own polling claim and the targets it names. Claim is nil when it has none.
	// Returns pgx.ErrNoRows for an unknown node.
	GetNodePoller(ctx context.Context, nodeID uuid.UUID) (*NodePoller, error)

	// GetObserverActivity returns bucketed heard-activity for an observer over the trailing window.
	// interval >= 1h is served from the hourly rollup. Returns pgx.ErrNoRows for an unknown observer.
	// Range and Interval on the result are left empty for the handler to fill.
	GetObserverActivity(ctx context.Context, observerID uuid.UUID, window, interval time.Duration, until time.Time) (*ObserverActivity, error)

	// GetObserverBrokerSignal returns when each of the observer's brokers last delivered a received packet and one
	// with signal. It is read fresh on every observer request: stripsSignal must not sit in a cache.
	GetObserverBrokerSignal(ctx context.Context, observerID uuid.UUID) ([]BrokerSignal, error)

	// GetObserverScopes returns the names of all transport scopes an observer has
	// been seen forwarding packets for, ordered alphabetically.
	GetObserverScopes(ctx context.Context, observerID uuid.UUID) ([]string, error)

	// ListObserverAdverts returns a paginated list of advert packets heard by an observer.
	// Pass cursor=0 to start from the beginning.
	ListObserverAdverts(ctx context.Context, observerID uuid.UUID, cursor int64, limit int32) (Page[AdvertObservation], error)

	// ListNodes returns a paginated list of nodes with optional filters.
	// When includeNeighbors is true, each NodeSummary's NeighborIDs field is
	// populated with the distinct set of neighbor node IDs (across all
	// IATAs); otherwise it's left nil to avoid the extra aggregation.
	// cursor is last_seen epoch ms of the last node; pageCursor wins over it.
	ListNodes(ctx context.Context, nodeType int16, iatas []string, supportsMultibytePaths, supportsMultibyteTraces, poller *bool, pubkey []byte, pubkeyPrefix, name, scope string, cursor int64, pageCursor *NodeCursor, limit int32, includeNeighbors bool) (NodePage, error)

	// ListLatestNodeReadings returns each polled node's newest trusted battery and temperature at or after since,
	// limited to nodes heard in iatas (all when empty). Nodes with neither value are left out.
	ListLatestNodeReadings(ctx context.Context, iatas []string, since time.Time) ([]NodeLatestReading, error)

	// ListNodesSorted is ListNodes in sort's order, paged by the previous page's cursor (nil for
	// the first page). Unnamed nodes come last in either name order; ties go newest first.
	ListNodesSorted(ctx context.Context, nodeType int16, iatas []string, supportsMultibytePaths, supportsMultibyteTraces, poller *bool, pubkey []byte, pubkeyPrefix, name, scope string, sort NodeSort, pageCursor *NodeSortCursor, limit int32, includeNeighbors bool) (NodePage, error)

	// GetNode returns full detail for a single node by UUID.
	// Returns nil, pgx.ErrNoRows if the node is not found.
	GetNode(ctx context.Context, nodeID uuid.UUID) (*Node, error)

	// GetNodesByIDs returns a map of node ID to resolved node details for the given IDs.
	GetNodesByIDs(ctx context.Context, ids []uuid.UUID) (map[uuid.UUID]*ResolvedNode, error)

	// GetNodeActivity returns hourly heard-activity for the packets a node originated over the trailing window.
	// Returns pgx.ErrNoRows for an unknown node. Range is left empty for the handler to fill.
	GetNodeActivity(ctx context.Context, nodeID uuid.UUID, window time.Duration) (*NodeActivity, error)

	// GetNodeActivityExact is GetNodeActivity without rounding the start up to a whole hour, and also counts the
	// distinct packets heard. Where raw rows for the first part-hour are gone it starts later and says so.
	GetNodeActivityExact(ctx context.Context, nodeID uuid.UUID, window time.Duration) (*NodeActivity, error)

	// FindEntities returns the nodes and observers a UUID, name or public key could mean, best match first.
	FindEntities(ctx context.Context, q EntityQuery) (EntityMatches, error)

	// ListNodeObservations returns a paginated list of packet observations originating from a node.
	// Newest packet first, then its newest observation; cursor is the previous page's last observation ID.
	// Pass cursor=0 to start from the beginning.
	ListNodeObservations(ctx context.Context, nodeID uuid.UUID, cursor int64, limit int32) (Page[PacketObservationSummary], error)

	// ListPackets returns a paginated list of packets with the latest observation rolled in.
	// Pass 0 for payloadType/routeType to skip those filters.
	// Pass nil for iatas, zero times for since/until to skip those filters.
	// Unfiltered lists order by global last_heard_at; when iatas are set, ordering
	// and the cursor are site-local (heard_at at the requested sites) instead.
	// cursor is epoch ms in either case; pass 0 to start from the beginning.
	// payloadTypes/routeTypes/scopes are OR'd within each filter, ANDed across filters; pass
	// nil/empty to skip a filter.
	// pageCursor wins over cursor on the global path; the IATA path ignores it.
	ListPackets(ctx context.Context, payloadTypes, routeTypes []int16, iatas []string, scopes []string, since, until time.Time, cursor int64, pageCursor *PacketCursor, limit int32) (PacketPage, error)

	// SearchPacketsByHashPrefix lists packets whose hash is in [lo, hi) (nil hi is unbounded),
	// newest last_heard_at first. Other filters behave as in ListPackets; iatas only
	// restricts membership, the cursor stays on global last_heard_at.
	SearchPacketsByHashPrefix(ctx context.Context, lo, hi []byte, payloadTypes, routeTypes []int16, iatas []string, scopes []string, since, until time.Time, cursor int64, limit int32) (Page[PacketSummary], error)

	// ListPacketsAfterID returns packets with observations after the given observation ID,
	// ordered oldest first. Used for WS reconnect backfill.
	ListPacketsAfterID(ctx context.Context, afterObservationID int64, payloadType, routeType int16, iatas []string, scope string, limit int32) ([]PacketSummary, error)

	// GetPacket returns full packet detail including all observations with radio settings.
	// Returns nil, pgx.ErrNoRows if not found.
	GetPacket(ctx context.Context, packetHash []byte) (*Packet, error)
	// GetRadioPresets returns radio preset usage grouped by preset and IATA(s).
	// Pass empty string for preset or nil iatas to skip those filters.
	GetRadioPresets(ctx context.Context, preset string, iatas []string) ([]RadioPreset, error)

	// GetObserverComparison compares distinct flood packets reported by two observers
	// during [since, until), optionally restricted to reception IATAs.
	GetObserverComparison(ctx context.Context, observerA, observerB uuid.UUID, since, until time.Time, iatas []string) (*ObserverComparison, error)

	// GetStatsOverview returns top-line network figures for the last 24 hours.
	// Pass nil iatas to return stats across all IATAs.
	GetStatsOverview(ctx context.Context, iatas []string) (*StatsOverview, error)

	// GetStatsObservations returns hourly observation counts for charting.
	// Pass nil for iatas to return stats across all IATAs.
	// since defines the start of the window; pass zero time for default (last 7 days).
	GetStatsObservations(ctx context.Context, iatas []string, since time.Time) ([]ObservationPoint, error)

	// GetStatsSeries returns hourly rollup metrics for [since, until), both on UTC hours.
	GetStatsSeries(ctx context.Context, since, until time.Time, iatas []string) (*StatsSeries, error)

	// GetSignalStats aggregates retained reception readings in [since, until).
	GetSignalStats(ctx context.Context, since, until time.Time, iatas []string) (*SignalStats, error)

	// GetPathStats counts received path entries and validated ordinary hash widths.
	GetPathStats(ctx context.Context, since, until time.Time, iatas []string) (*PathStats, error)

	// GetStatsPayloadBreakdown returns observation counts grouped by payload type.
	// Pass nil for iatas to return stats across all IATAs.
	// The window is [since, until) in whole hours; a zero since means the last 24h and a zero until no upper bound.
	GetStatsPayloadBreakdown(ctx context.Context, iatas []string, since, until time.Time) ([]PayloadBreakdownItem, error)

	// GetStatsTopNodes returns the top N nodes by observation count.
	// Pass nil for iatas to return stats across all IATAs.
	GetStatsTopNodes(ctx context.Context, iatas []string, since time.Time, limit int32) ([]TopNode, error)

	// GetStatsTopObservers returns the top N observers by observation count.
	// Pass nil for iatas to return stats across all IATAs.
	// since defines the start of the window; pass zero time for default (last 24h).
	GetStatsTopObservers(ctx context.Context, iatas []string, since time.Time, limit int32) ([]TopObserver, error)

	// GetStatsTopAdvertisers returns the top N nodes by distinct flood or direct ADVERT count,
	// ties broken by total adverts then public key.
	// Pass nil for iatas to return stats across all IATAs.
	// since defines the start of the window; pass zero time for default (last 24h).
	GetStatsTopAdvertisers(ctx context.Context, iatas []string, since time.Time, limit int32, sort AdvertiserSort) ([]TopAdvertiser, error)

	// GetStatsClockDrift returns repeaters/room servers whose most recent advert-derived
	// clock drift exceeds the configured threshold (nodes.clock_drift_threshold), worst
	// drift first. Pass nil for iatas to return across all IATAs. Unlike the other stats
	// endpoints this isn't time-windowed -- it reflects each node's current drift state.
	GetStatsClockDrift(ctx context.Context, iatas []string, limit int32) ([]ClockDriftEntry, error)

	// GetStatsTopTalkers returns the top N companion names by decrypted channel message count.
	// Pass nil for iatas to return stats across all IATAs.
	// since defines the start of the window; pass zero time for default (last 24h).
	GetStatsTopTalkers(ctx context.Context, iatas []string, since time.Time, limit int32) ([]TopTalker, error)

	// GetScopeStats returns aggregate packet, observer and node counts per transport scope.
	// Pass empty iatas for global totals. IATAs must be uppercase.
	GetScopeStats(ctx context.Context, iatas []string, since time.Time) ([]ScopeStats, error)

	// GetStatsNodeTypes returns node counts grouped by type, optionally filtered by IATA.
	GetStatsNodeTypes(ctx context.Context, iatas []string) ([]NodeTypeCount, error)

	// GetScopeNames returns the names of all configured transport scopes, ordered alphabetically.
	// Use when no geographic filter is applied — returns names only for a lightweight response.
	GetScopeNames(ctx context.Context) ([]string, error)

	// GetScopeByName returns full detail for a single scope by its normalized name (e.g. "#bc"),
	// including packet count, observer count, node count, and the list of IATAs it is active in.
	// Returns nil, pgx.ErrNoRows if the scope is not found.
	GetScopeByName(ctx context.Context, name string) (*ScopeDetail, error)

	// ListTraceTags returns trace tags newest first, keyset-paged on (cursor ms, cursorTag hex).
	ListTraceTags(ctx context.Context, iatas []string, scope, traceType string, since, until time.Time, cursor time.Time, cursorTag string, limit int32) ([]TraceTagSummary, error)

	// GetTraceByTag returns all packets for a given trace tag with resolved routes.
	GetTraceByTag(ctx context.Context, tag string) (*TraceDetail, error)

	// ListKnownRoutes returns known routes in any of iatas (empty means all), with an optional hop count.
	// A nonzero cursorID breaks ties within the cursor's millisecond.
	ListKnownRoutes(ctx context.Context, iatas []string, hopCount int32, cursor time.Time, cursorID int64, limit int32) ([]KnownRoute, error)

	// SearchKnownRoutes returns known routes in any of iatas (empty means all) running from a
	// source to a destination hash prefix, trimmed to that span.
	SearchKnownRoutes(ctx context.Context, iatas []string, fromHash, toHash string) ([]KnownRoute, error)

	// GetNodeNeighbors returns the neighbors of a node ordered by most recently seen.
	GetNodeNeighbors(ctx context.Context, nodeID uuid.UUID) ([]NodeNeighbor, error)

	// SearchCrossIATARoutes finds routes that cross IATA boundaries between
	// a source and destination hash; see CrossRouteSearch.
	SearchCrossIATARoutes(ctx context.Context, q CrossRouteSearch) ([]CrossIATARoute, error)

	// ListAreaCarriers ranks the relays that carried flood adverts from one set of areas to
	// another. ErrAreaWithoutPosition when an area cannot be placed.
	ListAreaCarriers(ctx context.Context, q AreaCarrierQuery) (*AreaCarriers, error)

	// AnalyzeCrossings counts the repeaters and steps on the paths of flood packets heard on both
	// sides. ErrTooMuchTraffic when the packets were heard too widely to read.
	AnalyzeCrossings(ctx context.Context, q CrossingQuery) (*Crossings, error)

	// GetNodeReach says where flood packets whose first hop is the node were heard. Nil when the
	// node is unknown, ErrNodeWithoutPosition when it cannot be placed.
	GetNodeReach(ctx context.Context, q NodeReachQuery) (*NodeReach, error)
}
