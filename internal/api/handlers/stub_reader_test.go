// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package handlers

import (
	"context"
	"encoding/json"
	"time"

	"github.com/MeshCore-Beacon/beacon-server/internal/api"
	"github.com/google/uuid"
)

// stubReader satisfies api.Reader with configurable function fields.
// Unset fields return zero values. Use it for both validation tests
// (leave all fields nil) and happy path tests (set only what you need).
type stubReader struct {
	brokerNames                  []string
	listObserverDirectory        func(context.Context, api.ObserverDirectoryQuery) (*api.ObserverDirectory, error)
	getStatsSeries               func(context.Context, time.Time, time.Time, []string) (*api.StatsSeries, error)
	getRouteEvidence             func(context.Context, string, string, api.RouteEvidenceQuery) (*api.RouteEvidence, error)
	getObserverComparison        func(context.Context, uuid.UUID, uuid.UUID, time.Time, time.Time, []string) (*api.ObserverComparison, error)
	listIATAs                    func(ctx context.Context) ([]api.IATA, error)
	getIATA                      func(ctx context.Context, iata string) (*api.IATA, error)
	getIATABorder                func(ctx context.Context, iata string) (json.RawMessage, error)
	listRegions                  func(ctx context.Context) ([]api.Region, error)
	getRegion                    func(ctx context.Context, regionID int32) (*api.Region, error)
	getRegionBySlug              func(ctx context.Context, slug string) (*api.Region, error)
	listChannels                 func(ctx context.Context, limit int32, hash []byte, iatas []string, keyKnown *bool, cursor int64, pageCursor *api.ChannelCursor) (api.ChannelPage, error)
	getChannel                   func(ctx context.Context, channelID int32) (*api.Channel, error)
	listChannelMessages          func(ctx context.Context, channelID *int32, since time.Time, limit int32, iatas []string, scope string, cursor int64) (api.Page[api.ChannelMessage], error)
	listChannelMessagesByHash    func(ctx context.Context, hash []byte, since time.Time, limit int32, iatas []string, scope string, cursor int64) (api.Page[api.ChannelMessage], error)
	listMessagesAfterID          func(ctx context.Context, afterID int64, iatas []string, scope string, limit int32) ([]api.ChannelMessage, error)
	listObservers                func(ctx context.Context, iatas []string, observerType, broker, status, name, scope string, cursor int64, pageCursor *api.ObserverCursor, limit int32) (api.ObserverPage, error)
	getObserver                  func(ctx context.Context, observerID uuid.UUID) (*api.Observer, error)
	getObserverTelemetry         func(ctx context.Context, observerID uuid.UUID, since, until time.Time, afterID int64) (*api.ObserverTelemetry, error)
	getObserverTelemetryBucketed func(ctx context.Context, observerID uuid.UUID, since, until time.Time, bucketHours int32) ([]api.ObserverTelemetryPoint, error)
	getNodeReadings              func(ctx context.Context, nodeID uuid.UUID, since, until time.Time, includeUntrusted bool) ([]api.NodeReading, bool, int, error)
	getNodePolling               func(ctx context.Context, nodeID uuid.UUID) (*api.NodePolling, error)
	getNodePoller                func(ctx context.Context, nodeID uuid.UUID) (*api.NodePoller, error)
	listLatestNodeReadings       func(ctx context.Context, iatas []string, since time.Time) ([]api.NodeLatestReading, error)
	getObserverActivity          func(ctx context.Context, observerID uuid.UUID, window, interval time.Duration, until time.Time) (*api.ObserverActivity, error)
	getObserverScopes            func(ctx context.Context, observerID uuid.UUID) ([]string, error)
	listObserverAdverts          func(ctx context.Context, observerID uuid.UUID, cursor int64, limit int32) (api.Page[api.AdvertObservation], error)
	listNodes                    func(ctx context.Context, nodeType int16, iatas []string, supportsMultibytePaths, supportsMultibyteTraces, poller *bool, pubkey []byte, pubkeyPrefix, name, scope string, cursor int64, pageCursor *api.NodeCursor, limit int32, includeNeighbors bool) (api.NodePage, error)
	listNodesSorted              func(ctx context.Context, nodeType int16, iatas []string, supportsMultibytePaths, supportsMultibyteTraces, poller *bool, pubkey []byte, pubkeyPrefix, name, scope string, sort api.NodeSort, pageCursor *api.NodeSortCursor, limit int32, includeNeighbors bool) (api.NodePage, error)
	getNode                      func(ctx context.Context, nodeID uuid.UUID) (*api.Node, error)
	getNodeNeighbors             func(ctx context.Context, nodeID uuid.UUID) ([]api.NodeNeighbor, error)
	getNodeActivity              func(ctx context.Context, nodeID uuid.UUID, window time.Duration) (*api.NodeActivity, error)
	getNodeActivityExact         func(ctx context.Context, nodeID uuid.UUID, window time.Duration) (*api.NodeActivity, error)
	findEntities                 func(ctx context.Context, q api.EntityQuery) (api.EntityMatches, error)
	listNodeObservations         func(ctx context.Context, nodeID uuid.UUID, cursor int64, limit int32) (api.Page[api.PacketObservationSummary], error)
	searchPacketsByHashPrefix    func(ctx context.Context, lo, hi []byte, payloadTypes, routeTypes []int16, iatas []string, scopes []string, since, until time.Time, cursor int64, limit int32) (api.Page[api.PacketSummary], error)
	listPackets                  func(ctx context.Context, payloadTypes, routeTypes []int16, iatas []string, scopes []string, since, until time.Time, cursor int64, pageCursor *api.PacketCursor, limit int32) (api.PacketPage, error)
	listPacketsAfterID           func(ctx context.Context, afterObservationID int64, payloadType, routeType int16, iatas []string, scope string, limit int32) ([]api.PacketSummary, error)
	getPacket                    func(ctx context.Context, packetHash []byte) (*api.Packet, error)
	getRadioPresets              func(ctx context.Context, preset string, iatas []string) ([]api.RadioPreset, error)
	getStatsOverview             func(ctx context.Context, iatas []string) (*api.StatsOverview, error)
	getStatsObservations         func(ctx context.Context, iatas []string, since time.Time) ([]api.ObservationPoint, error)
	getStatsPayloadBreakdown     func(ctx context.Context, iatas []string, since, until time.Time) ([]api.PayloadBreakdownItem, error)
	getStatsTopNodes             func(ctx context.Context, iatas []string, since time.Time, limit int32) ([]api.TopNode, error)
	getStatsTopObservers         func(ctx context.Context, iatas []string, since time.Time, limit int32) ([]api.TopObserver, error)
	getStatsTopAdvertisers       func(ctx context.Context, iatas []string, since time.Time, limit int32, sort api.AdvertiserSort) ([]api.TopAdvertiser, error)
	getStatsClockDrift           func(ctx context.Context, iatas []string, limit int32) ([]api.ClockDriftEntry, error)
	getStatsTopTalkers           func(ctx context.Context, iatas []string, since time.Time, limit int32) ([]api.TopTalker, error)
	getScopeStats                func(ctx context.Context, iatas []string, since time.Time) ([]api.ScopeStats, error)
	getStatsNodeTypes            func(ctx context.Context, iatas []string) ([]api.NodeTypeCount, error)
	getScopeNames                func(ctx context.Context) ([]string, error)
	getScopeByName               func(ctx context.Context, name string) (*api.ScopeDetail, error)
	listTraceTags                func(ctx context.Context, iatas []string, scope, traceType string, since, until time.Time, cursor time.Time, cursorTag string, limit int32) ([]api.TraceTagSummary, error)
	getTraceByTag                func(ctx context.Context, tag string) (*api.TraceDetail, error)
	listKnownRoutes              func(ctx context.Context, iatas []string, hopCount int32, cursor time.Time, cursorID int64, limit int32) ([]api.KnownRoute, error)
	searchKnownRoutes            func(ctx context.Context, iatas []string, fromHash, toHash string) ([]api.KnownRoute, error)
	searchCrossIATARoutes        func(ctx context.Context, q api.CrossRouteSearch) ([]api.CrossIATARoute, error)
	listAreaCarriers             func(context.Context, api.AreaCarrierQuery) (*api.AreaCarriers, error)
	analyzeCrossings             func(context.Context, api.CrossingQuery) (*api.Crossings, error)
	getNodeReach                 func(context.Context, api.NodeReachQuery) (*api.NodeReach, error)
	getNodesByIDs                func(ctx context.Context, ids []uuid.UUID) (map[uuid.UUID]*api.ResolvedNode, error)
}

func (s stubReader) GetSignalStats(context.Context, time.Time, time.Time, []string) (*api.SignalStats, error) {
	return nil, nil
}

func (s stubReader) GetStatsSeries(ctx context.Context, since, until time.Time, iatas []string) (*api.StatsSeries, error) {
	if s.getStatsSeries != nil {
		return s.getStatsSeries(ctx, since, until, iatas)
	}
	return &api.StatsSeries{}, nil
}

func (s stubReader) GetPathStats(context.Context, time.Time, time.Time, []string) (*api.PathStats, error) {
	return nil, nil
}

func (s stubReader) GetObserverComparison(ctx context.Context, a, b uuid.UUID, since, until time.Time, iatas []string) (*api.ObserverComparison, error) {
	if s.getObserverComparison != nil {
		return s.getObserverComparison(ctx, a, b, since, until, iatas)
	}
	return nil, nil
}

func (s stubReader) ListIATAs(ctx context.Context) ([]api.IATA, error) {
	if s.listIATAs != nil {
		return s.listIATAs(ctx)
	}
	return nil, nil
}

func (s stubReader) GetIATA(ctx context.Context, iata string) (*api.IATA, error) {
	if s.getIATA != nil {
		return s.getIATA(ctx, iata)
	}
	return nil, nil
}

func (s stubReader) GetIATABorder(ctx context.Context, iata string) (json.RawMessage, error) {
	if s.getIATABorder != nil {
		return s.getIATABorder(ctx, iata)
	}
	return nil, nil
}

func (s stubReader) ListRegions(ctx context.Context) ([]api.Region, error) {
	if s.listRegions != nil {
		return s.listRegions(ctx)
	}
	return nil, nil
}

func (s stubReader) GetRegion(ctx context.Context, regionID int32) (*api.Region, error) {
	if s.getRegion != nil {
		return s.getRegion(ctx, regionID)
	}
	return nil, nil
}

func (s stubReader) GetRegionBySlug(ctx context.Context, slug string) (*api.Region, error) {
	if s.getRegionBySlug != nil {
		return s.getRegionBySlug(ctx, slug)
	}
	return nil, nil
}

func (s stubReader) ListChannels(ctx context.Context, limit int32, hash []byte, iatas []string, keyKnown *bool, cursor int64, pageCursor *api.ChannelCursor) (api.ChannelPage, error) {
	if s.listChannels != nil {
		return s.listChannels(ctx, limit, hash, iatas, keyKnown, cursor, pageCursor)
	}
	return api.ChannelPage{}, nil
}

func (s stubReader) GetChannel(ctx context.Context, channelID int32) (*api.Channel, error) {
	if s.getChannel != nil {
		return s.getChannel(ctx, channelID)
	}
	return nil, nil
}

func (s stubReader) ListChannelMessages(ctx context.Context, channelID *int32, since time.Time, limit int32, iatas []string, scope string, cursor int64) (api.Page[api.ChannelMessage], error) {
	if s.listChannelMessages != nil {
		return s.listChannelMessages(ctx, channelID, since, limit, iatas, scope, cursor)
	}
	return api.Page[api.ChannelMessage]{}, nil
}

func (s stubReader) ListChannelMessagesByHash(ctx context.Context, hash []byte, since time.Time, limit int32, iatas []string, scope string, cursor int64) (api.Page[api.ChannelMessage], error) {
	if s.listChannelMessagesByHash != nil {
		return s.listChannelMessagesByHash(ctx, hash, since, limit, iatas, scope, cursor)
	}
	return api.Page[api.ChannelMessage]{}, nil
}

func (s stubReader) ListMessagesAfterID(ctx context.Context, afterID int64, iatas []string, scope string, limit int32) ([]api.ChannelMessage, error) {
	if s.listMessagesAfterID != nil {
		return s.listMessagesAfterID(ctx, afterID, iatas, scope, limit)
	}
	return nil, nil
}

func (s stubReader) ListObservers(ctx context.Context, iatas []string, observerType, broker, status, name, scope string, cursor int64, pageCursor *api.ObserverCursor, limit int32) (api.ObserverPage, error) {
	if s.listObservers != nil {
		return s.listObservers(ctx, iatas, observerType, broker, status, name, scope, cursor, pageCursor, limit)
	}
	return api.ObserverPage{}, nil
}

func (s stubReader) GetObserverBrokerSignal(context.Context, uuid.UUID) ([]api.BrokerSignal, error) {
	return nil, nil
}

func (s stubReader) GetObserver(ctx context.Context, observerID uuid.UUID) (*api.Observer, error) {
	if s.getObserver != nil {
		return s.getObserver(ctx, observerID)
	}
	return nil, nil
}

func (s stubReader) GetNodeReadings(ctx context.Context, nodeID uuid.UUID, since, until time.Time, includeUntrusted bool) ([]api.NodeReading, bool, int, error) {
	if s.getNodeReadings != nil {
		return s.getNodeReadings(ctx, nodeID, since, until, includeUntrusted)
	}
	return nil, false, 0, nil
}

func (s stubReader) ListLatestNodeReadings(ctx context.Context, iatas []string, since time.Time) ([]api.NodeLatestReading, error) {
	if s.listLatestNodeReadings != nil {
		return s.listLatestNodeReadings(ctx, iatas, since)
	}
	return nil, nil
}

func (s stubReader) GetNodePolling(ctx context.Context, nodeID uuid.UUID) (*api.NodePolling, error) {
	if s.getNodePolling != nil {
		return s.getNodePolling(ctx, nodeID)
	}
	return &api.NodePolling{}, nil
}

func (s stubReader) ListObserverBrokerNames(context.Context) ([]string, error) {
	return s.brokerNames, nil
}

func (s stubReader) GetNodePoller(ctx context.Context, nodeID uuid.UUID) (*api.NodePoller, error) {
	if s.getNodePoller != nil {
		return s.getNodePoller(ctx, nodeID)
	}
	return &api.NodePoller{}, nil
}

func (s stubReader) GetObserverTelemetry(ctx context.Context, observerID uuid.UUID, since, until time.Time, afterID int64) (*api.ObserverTelemetry, error) {
	if s.getObserverTelemetry != nil {
		return s.getObserverTelemetry(ctx, observerID, since, until, afterID)
	}
	return nil, nil
}

func (s stubReader) GetObserverTelemetryBucketed(ctx context.Context, observerID uuid.UUID, since, until time.Time, bucketHours int32) ([]api.ObserverTelemetryPoint, error) {
	if s.getObserverTelemetryBucketed != nil {
		return s.getObserverTelemetryBucketed(ctx, observerID, since, until, bucketHours)
	}
	return nil, nil
}

func (s stubReader) GetObserverActivity(ctx context.Context, observerID uuid.UUID, window, interval time.Duration, until time.Time) (*api.ObserverActivity, error) {
	if s.getObserverActivity != nil {
		return s.getObserverActivity(ctx, observerID, window, interval, until)
	}
	return nil, nil
}

func (s stubReader) GetObserverScopes(ctx context.Context, observerID uuid.UUID) ([]string, error) {
	if s.getObserverScopes != nil {
		return s.getObserverScopes(ctx, observerID)
	}
	return nil, nil
}

func (s stubReader) ListObserverAdverts(ctx context.Context, observerID uuid.UUID, cursor int64, limit int32) (api.Page[api.AdvertObservation], error) {
	if s.listObserverAdverts != nil {
		return s.listObserverAdverts(ctx, observerID, cursor, limit)
	}
	return api.Page[api.AdvertObservation]{}, nil
}

func (s stubReader) ListNodes(ctx context.Context, nodeType int16, iatas []string, supportsMultibytePaths, supportsMultibyteTraces, poller *bool, pubkey []byte, pubkeyPrefix, name, scope string, cursor int64, pageCursor *api.NodeCursor, limit int32, includeNeighbors bool) (api.NodePage, error) {
	if s.listNodes != nil {
		return s.listNodes(ctx, nodeType, iatas, supportsMultibytePaths, supportsMultibyteTraces, poller, pubkey, pubkeyPrefix, name, scope, cursor, pageCursor, limit, includeNeighbors)
	}
	return api.NodePage{}, nil
}

func (s stubReader) ListNodesSorted(ctx context.Context, nodeType int16, iatas []string, supportsMultibytePaths, supportsMultibyteTraces, poller *bool, pubkey []byte, pubkeyPrefix, name, scope string, sort api.NodeSort, pageCursor *api.NodeSortCursor, limit int32, includeNeighbors bool) (api.NodePage, error) {
	if s.listNodesSorted != nil {
		return s.listNodesSorted(ctx, nodeType, iatas, supportsMultibytePaths, supportsMultibyteTraces, poller, pubkey, pubkeyPrefix, name, scope, sort, pageCursor, limit, includeNeighbors)
	}
	return api.NodePage{}, nil
}

func (s stubReader) GetNode(ctx context.Context, nodeID uuid.UUID) (*api.Node, error) {
	if s.getNode != nil {
		return s.getNode(ctx, nodeID)
	}
	return nil, nil
}

func (s stubReader) GetNodeNeighbors(ctx context.Context, nodeID uuid.UUID) ([]api.NodeNeighbor, error) {
	if s.getNodeNeighbors != nil {
		return s.getNodeNeighbors(ctx, nodeID)
	}
	return nil, nil
}

func (s stubReader) GetNodeActivityExact(ctx context.Context, nodeID uuid.UUID, window time.Duration) (*api.NodeActivity, error) {
	if s.getNodeActivityExact != nil {
		return s.getNodeActivityExact(ctx, nodeID, window)
	}
	return nil, nil
}

func (s stubReader) FindEntities(ctx context.Context, q api.EntityQuery) (api.EntityMatches, error) {
	if s.findEntities != nil {
		return s.findEntities(ctx, q)
	}
	return api.EntityMatches{}, nil
}

func (s stubReader) GetNodeActivity(ctx context.Context, nodeID uuid.UUID, window time.Duration) (*api.NodeActivity, error) {
	if s.getNodeActivity != nil {
		return s.getNodeActivity(ctx, nodeID, window)
	}
	return nil, nil
}

func (s stubReader) ListNodeObservations(ctx context.Context, nodeID uuid.UUID, cursor int64, limit int32) (api.Page[api.PacketObservationSummary], error) {
	if s.listNodeObservations != nil {
		return s.listNodeObservations(ctx, nodeID, cursor, limit)
	}
	return api.Page[api.PacketObservationSummary]{}, nil
}

func (s stubReader) ListPackets(ctx context.Context, payloadTypes, routeTypes []int16, iatas []string, scopes []string, since, until time.Time, cursor int64, pageCursor *api.PacketCursor, limit int32) (api.PacketPage, error) {
	if s.listPackets != nil {
		return s.listPackets(ctx, payloadTypes, routeTypes, iatas, scopes, since, until, cursor, pageCursor, limit)
	}
	return api.PacketPage{}, nil
}

func (s stubReader) SearchPacketsByHashPrefix(ctx context.Context, lo, hi []byte, payloadTypes, routeTypes []int16, iatas []string, scopes []string, since, until time.Time, cursor int64, limit int32) (api.Page[api.PacketSummary], error) {
	if s.searchPacketsByHashPrefix != nil {
		return s.searchPacketsByHashPrefix(ctx, lo, hi, payloadTypes, routeTypes, iatas, scopes, since, until, cursor, limit)
	}
	return api.Page[api.PacketSummary]{}, nil
}

func (s stubReader) ListPacketsAfterID(ctx context.Context, afterObservationID int64, payloadType, routeType int16, iatas []string, scope string, limit int32) ([]api.PacketSummary, error) {
	if s.listPacketsAfterID != nil {
		return s.listPacketsAfterID(ctx, afterObservationID, payloadType, routeType, iatas, scope, limit)
	}
	return nil, nil
}

func (s stubReader) GetPacket(ctx context.Context, packetHash []byte) (*api.Packet, error) {
	if s.getPacket != nil {
		return s.getPacket(ctx, packetHash)
	}
	return nil, nil
}

func (s stubReader) GetRadioPresets(ctx context.Context, preset string, iatas []string) ([]api.RadioPreset, error) {
	if s.getRadioPresets != nil {
		return s.getRadioPresets(ctx, preset, iatas)
	}
	return nil, nil
}

func (s stubReader) GetStatsOverview(ctx context.Context, iatas []string) (*api.StatsOverview, error) {
	if s.getStatsOverview != nil {
		return s.getStatsOverview(ctx, iatas)
	}
	return nil, nil
}

func (s stubReader) GetStatsObservations(ctx context.Context, iatas []string, since time.Time) ([]api.ObservationPoint, error) {
	if s.getStatsObservations != nil {
		return s.getStatsObservations(ctx, iatas, since)
	}
	return nil, nil
}

func (s stubReader) GetStatsPayloadBreakdown(ctx context.Context, iatas []string, since, until time.Time) ([]api.PayloadBreakdownItem, error) {
	if s.getStatsPayloadBreakdown != nil {
		return s.getStatsPayloadBreakdown(ctx, iatas, since, until)
	}
	return nil, nil
}

func (s stubReader) GetStatsTopNodes(ctx context.Context, iatas []string, since time.Time, limit int32) ([]api.TopNode, error) {
	if s.getStatsTopNodes != nil {
		return s.getStatsTopNodes(ctx, iatas, since, limit)
	}
	return nil, nil
}

func (s stubReader) GetStatsTopObservers(ctx context.Context, iatas []string, since time.Time, limit int32) ([]api.TopObserver, error) {
	if s.getStatsTopObservers != nil {
		return s.getStatsTopObservers(ctx, iatas, since, limit)
	}
	return nil, nil
}

func (s stubReader) GetStatsTopAdvertisers(ctx context.Context, iatas []string, since time.Time, limit int32, sort api.AdvertiserSort) ([]api.TopAdvertiser, error) {
	if s.getStatsTopAdvertisers != nil {
		return s.getStatsTopAdvertisers(ctx, iatas, since, limit, sort)
	}
	return nil, nil
}

func (s stubReader) GetStatsClockDrift(ctx context.Context, iatas []string, limit int32) ([]api.ClockDriftEntry, error) {
	if s.getStatsClockDrift != nil {
		return s.getStatsClockDrift(ctx, iatas, limit)
	}
	return nil, nil
}

func (s stubReader) GetStatsTopTalkers(ctx context.Context, iatas []string, since time.Time, limit int32) ([]api.TopTalker, error) {
	if s.getStatsTopTalkers != nil {
		return s.getStatsTopTalkers(ctx, iatas, since, limit)
	}
	return nil, nil
}

func (s stubReader) GetScopeStats(ctx context.Context, iatas []string, since time.Time) ([]api.ScopeStats, error) {
	if s.getScopeStats != nil {
		return s.getScopeStats(ctx, iatas, since)
	}
	return nil, nil
}

func (s stubReader) GetStatsNodeTypes(ctx context.Context, iatas []string) ([]api.NodeTypeCount, error) {
	if s.getStatsNodeTypes != nil {
		return s.getStatsNodeTypes(ctx, iatas)
	}
	return nil, nil
}

func (s stubReader) GetScopeNames(ctx context.Context) ([]string, error) {
	if s.getScopeNames != nil {
		return s.getScopeNames(ctx)
	}
	return nil, nil
}

func (s stubReader) GetScopeByName(ctx context.Context, name string) (*api.ScopeDetail, error) {
	if s.getScopeByName != nil {
		return s.getScopeByName(ctx, name)
	}
	return nil, nil
}

func (s stubReader) ListTraceTags(ctx context.Context, iatas []string, scope, traceType string, since, until time.Time, cursor time.Time, cursorTag string, limit int32) ([]api.TraceTagSummary, error) {
	if s.listTraceTags != nil {
		return s.listTraceTags(ctx, iatas, scope, traceType, since, until, cursor, cursorTag, limit)
	}
	return nil, nil
}

func (s stubReader) GetTraceByTag(ctx context.Context, tag string) (*api.TraceDetail, error) {
	if s.getTraceByTag != nil {
		return s.getTraceByTag(ctx, tag)
	}
	return nil, nil
}

func (s stubReader) ListKnownRoutes(ctx context.Context, iatas []string, hopCount int32, cursor time.Time, cursorID int64, limit int32) ([]api.KnownRoute, error) {
	if s.listKnownRoutes != nil {
		return s.listKnownRoutes(ctx, iatas, hopCount, cursor, cursorID, limit)
	}
	return nil, nil
}

func (s stubReader) SearchKnownRoutes(ctx context.Context, iatas []string, fromHash, toHash string) ([]api.KnownRoute, error) {
	if s.searchKnownRoutes != nil {
		return s.searchKnownRoutes(ctx, iatas, fromHash, toHash)
	}
	return nil, nil
}

func (s stubReader) SearchCrossIATARoutes(ctx context.Context, q api.CrossRouteSearch) ([]api.CrossIATARoute, error) {
	if s.searchCrossIATARoutes != nil {
		return s.searchCrossIATARoutes(ctx, q)
	}
	return nil, nil
}

func (s stubReader) GetNodesByIDs(ctx context.Context, ids []uuid.UUID) (map[uuid.UUID]*api.ResolvedNode, error) {
	if s.getNodesByIDs != nil {
		return s.getNodesByIDs(ctx, ids)
	}
	return nil, nil
}

func (s stubReader) GetRouteEvidence(ctx context.Context, iata, key string, q api.RouteEvidenceQuery) (*api.RouteEvidence, error) {
	if s.getRouteEvidence != nil {
		return s.getRouteEvidence(ctx, iata, key, q)
	}
	return nil, nil
}

func (s stubReader) ListObserverDirectory(ctx context.Context, q api.ObserverDirectoryQuery) (*api.ObserverDirectory, error) {
	if s.listObserverDirectory != nil {
		return s.listObserverDirectory(ctx, q)
	}
	return nil, nil
}

func (s stubReader) ListAreaCarriers(ctx context.Context, q api.AreaCarrierQuery) (*api.AreaCarriers, error) {
	if s.listAreaCarriers != nil {
		return s.listAreaCarriers(ctx, q)
	}
	return &api.AreaCarriers{Carriers: []api.AreaCarrier{}}, nil
}

func (s stubReader) AnalyzeCrossings(ctx context.Context, q api.CrossingQuery) (*api.Crossings, error) {
	if s.analyzeCrossings != nil {
		return s.analyzeCrossings(ctx, q)
	}
	return &api.Crossings{}, nil
}

func (s stubReader) GetNodeReach(ctx context.Context, q api.NodeReachQuery) (*api.NodeReach, error) {
	if s.getNodeReach != nil {
		return s.getNodeReach(ctx, q)
	}
	return &api.NodeReach{}, nil
}
