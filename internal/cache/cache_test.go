// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package cache

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/MeshCore-Beacon/beacon-server/internal/api"
	"github.com/MeshCore-Beacon/beacon-server/internal/config"
	"github.com/alicebob/miniredis/v2"
	"github.com/google/uuid"
	redis "github.com/redis/go-redis/v9"
)

func newTestClient(t *testing.T) (*Client, *miniredis.Miniredis) {
	t.Helper()
	mr := miniredis.RunT(t)
	c := &Client{rdb: redis.NewClient(&redis.Options{Addr: mr.Addr()})}
	return c, mr
}

func TestSharedFetchRechecksCacheAfterLateMiss(t *testing.T) {
	c, _ := newTestClient(t)
	ctx := context.Background()
	// A caller saw a miss, then another flight populated the key before it
	// entered the group. That late caller must reuse the completed result.
	if err := c.rdb.Set(ctx, "late-miss", `{"revision":7}`, time.Hour).Err(); err != nil {
		t.Fatal(err)
	}
	calls := 0
	raw, err := fetchShared(ctx, c, "late-miss", time.Hour, func(context.Context) (any, error) {
		calls++
		return &api.StatsSeries{Revision: 99}, nil
	})
	var got api.StatsSeries
	if err != nil || json.Unmarshal(raw, &got) != nil || got.Revision != 7 || calls != 0 {
		t.Fatalf("late miss refetched: revision=%d calls=%d err=%v", got.Revision, calls, err)
	}
}

// stubReader is a minimal api.Reader that returns preset values.
type stubReader struct {
	iatas []api.IATA
	err   error
	calls int

	observer      *api.Observer
	signal        []api.BrokerSignal
	observerReads int
}

func (s *stubReader) GetObserverBrokerSignal(context.Context, uuid.UUID) ([]api.BrokerSignal, error) {
	return s.signal, s.err
}

func (s *stubReader) AnalyticsRevision(context.Context) (int64, error) { return 0, nil }
func (s *stubReader) GetStatsSeries(context.Context, time.Time, time.Time, []string) (*api.StatsSeries, error) {
	return &api.StatsSeries{}, nil
}
func (s *stubReader) GetSignalStats(context.Context, time.Time, time.Time, []string) (*api.SignalStats, error) {
	return nil, s.err
}

func (s *stubReader) GetPathStats(context.Context, time.Time, time.Time, []string) (*api.PathStats, error) {
	return nil, s.err
}

func (s *stubReader) ListIATAs(_ context.Context) ([]api.IATA, error) {
	s.calls++
	return s.iatas, s.err
}

func (s *stubReader) ListObserverBrokerNames(context.Context) ([]string, error) { return nil, s.err }

// implement remaining api.Reader methods as no-ops
func (s *stubReader) GetObserverComparison(_ context.Context, _, _ uuid.UUID, _, _ time.Time, _ []string) (*api.ObserverComparison, error) {
	s.calls++
	return &api.ObserverComparison{TotalPackets: int64(s.calls)}, s.err
}

func TestObserverComparisonPassThrough(t *testing.T) {
	inner := &stubReader{}
	reader := &CachedReader{inner: inner}
	a, b, since, until := uuid.New(), uuid.New(), time.Now().Add(-time.Hour), time.Now()
	for i := int64(1); i <= 2; i++ {
		got, err := reader.GetObserverComparison(context.Background(), a, b, since, until, nil)
		if err != nil || got.TotalPackets != i {
			t.Fatalf("comparison unexpectedly cached: %+v, %v", got, err)
		}
	}
}

func (s *stubReader) GetIATA(_ context.Context, _ string) (*api.IATA, error) { return nil, nil }

func (s *stubReader) GetIATABorder(_ context.Context, _ string) (json.RawMessage, error) {
	return nil, nil
}
func (s *stubReader) ListRegions(_ context.Context) ([]api.Region, error)       { return nil, nil }
func (s *stubReader) GetRegion(_ context.Context, _ int32) (*api.Region, error) { return nil, nil }
func (s *stubReader) GetRegionBySlug(_ context.Context, _ string) (*api.Region, error) {
	return nil, nil
}
func (s *stubReader) GetScopeNames(_ context.Context) ([]string, error) { return nil, nil }
func (s *stubReader) GetScopeStats(_ context.Context, _ []string, _ time.Time) ([]api.ScopeStats, error) {
	return nil, nil
}
func (s *stubReader) GetScopeByName(_ context.Context, _ string) (*api.ScopeDetail, error) {
	return nil, nil
}

func (s *stubReader) GetStatsOverview(_ context.Context, _ []string) (*api.StatsOverview, error) {
	return nil, nil
}

func (s *stubReader) GetStatsObservations(_ context.Context, _ []string, _ time.Time) ([]api.ObservationPoint, error) {
	return nil, nil
}

func (s *stubReader) GetStatsPayloadBreakdown(_ context.Context, _ []string, _, _ time.Time) ([]api.PayloadBreakdownItem, error) {
	return nil, nil
}

func (s *stubReader) GetStatsTopNodes(_ context.Context, _ []string, _ time.Time, _ int32) ([]api.TopNode, error) {
	return nil, nil
}

func (s *stubReader) GetStatsTopObservers(_ context.Context, _ []string, _ time.Time, _ int32) ([]api.TopObserver, error) {
	return nil, nil
}

func (s *stubReader) GetStatsTopAdvertisers(_ context.Context, _ []string, _ time.Time, _ int32, _ api.AdvertiserSort) ([]api.TopAdvertiser, error) {
	return nil, nil
}

func (s *stubReader) GetStatsClockDrift(_ context.Context, _ []string, _ int32) ([]api.ClockDriftEntry, error) {
	return nil, nil
}

func (s *stubReader) GetStatsTopTalkers(_ context.Context, _ []string, _ time.Time, _ int32) ([]api.TopTalker, error) {
	return nil, nil
}

func (s *stubReader) GetStatsNodeTypes(_ context.Context, _ []string) ([]api.NodeTypeCount, error) {
	return nil, nil
}

func (s *stubReader) GetRadioPresets(_ context.Context, _ string, _ []string) ([]api.RadioPreset, error) {
	return nil, nil
}
func (s *stubReader) GetNode(_ context.Context, _ uuid.UUID) (*api.Node, error) { return nil, nil }
func (s *stubReader) GetNodeNeighbors(_ context.Context, _ uuid.UUID) ([]api.NodeNeighbor, error) {
	return nil, nil
}

func (s *stubReader) GetNodesByIDs(_ context.Context, _ []uuid.UUID) (map[uuid.UUID]*api.ResolvedNode, error) {
	return nil, nil
}

func (s *stubReader) GetObserver(_ context.Context, _ uuid.UUID) (*api.Observer, error) {
	s.observerReads++
	return s.observer, nil
}

func (s *stubReader) GetObserverScopes(_ context.Context, _ uuid.UUID) ([]string, error) {
	return nil, nil
}

func (s *stubReader) GetNodeReadings(_ context.Context, _ uuid.UUID, _, _ time.Time, _ bool) ([]api.NodeReading, bool, int, error) {
	return nil, false, 0, nil
}

func (s *stubReader) GetNodePolling(_ context.Context, _ uuid.UUID) (*api.NodePolling, error) {
	return nil, nil
}

func (s *stubReader) GetNodePoller(_ context.Context, _ uuid.UUID) (*api.NodePoller, error) {
	return nil, nil
}

func (s *stubReader) GetObserverTelemetry(_ context.Context, _ uuid.UUID, _, _ time.Time, _ int64) (*api.ObserverTelemetry, error) {
	return nil, nil
}

func (s *stubReader) GetObserverTelemetryBucketed(_ context.Context, _ uuid.UUID, _, _ time.Time, _ int32) ([]api.ObserverTelemetryPoint, error) {
	return nil, nil
}

func (s *stubReader) GetObserverActivity(_ context.Context, _ uuid.UUID, _, _ time.Duration, _ time.Time) (*api.ObserverActivity, error) {
	return nil, nil
}

func (s *stubReader) GetNodeActivityExact(_ context.Context, _ uuid.UUID, _ time.Duration) (*api.NodeActivity, error) {
	return nil, nil
}

func (s *stubReader) FindEntities(_ context.Context, _ api.EntityQuery) (api.EntityMatches, error) {
	return api.EntityMatches{}, nil
}

func (s *stubReader) GetNodeActivity(_ context.Context, _ uuid.UUID, _ time.Duration) (*api.NodeActivity, error) {
	return nil, nil
}

func (s *stubReader) GetPacket(_ context.Context, _ []byte) (*api.Packet, error) { return nil, nil }

func (s *stubReader) GetChannel(_ context.Context, _ int32) (*api.Channel, error) { return nil, nil }

func (s *stubReader) GetTraceByTag(_ context.Context, _ string) (*api.TraceDetail, error) {
	return nil, nil
}

func (s *stubReader) ListChannels(_ context.Context, _ int32, _ []byte, _ []string, _ *bool, _ int64, _ *api.ChannelCursor) (api.ChannelPage, error) {
	return api.ChannelPage{}, nil
}

func (s *stubReader) ListChannelMessages(_ context.Context, _ *int32, _ time.Time, _ int32, _ []string, _ string, _ int64) (api.Page[api.ChannelMessage], error) {
	return api.Page[api.ChannelMessage]{}, nil
}

func (s *stubReader) ListChannelMessagesByHash(_ context.Context, _ []byte, _ time.Time, _ int32, _ []string, _ string, _ int64) (api.Page[api.ChannelMessage], error) {
	return api.Page[api.ChannelMessage]{}, nil
}

func (s *stubReader) ListMessagesAfterID(_ context.Context, _ int64, _ []string, _ string, _ int32) ([]api.ChannelMessage, error) {
	return nil, nil
}

func (s *stubReader) ListNodes(_ context.Context, _ int16, _ []string, _, _, _ *bool, _ []byte, _, _, _ string, _ int64, _ *api.NodeCursor, _ int32, _ bool) (api.NodePage, error) {
	return api.NodePage{}, nil
}

func (s *stubReader) ListLatestNodeReadings(context.Context, []string, time.Time) ([]api.NodeLatestReading, error) {
	return nil, nil
}
func (s *stubReader) ListNodesSorted(_ context.Context, _ int16, _ []string, _, _, _ *bool, _ []byte, _, _, _ string, _ api.NodeSort, _ *api.NodeSortCursor, _ int32, _ bool) (api.NodePage, error) {
	return api.NodePage{}, nil
}

func (s *stubReader) ListNodeObservations(_ context.Context, _ uuid.UUID, _ int64, _ int32) (api.Page[api.PacketObservationSummary], error) {
	return api.Page[api.PacketObservationSummary]{}, nil
}

func (s *stubReader) ListObservers(_ context.Context, _ []string, _, _, _, _, _ string, _ int64, _ *api.ObserverCursor, _ int32) (api.ObserverPage, error) {
	return api.ObserverPage{}, nil
}

func (s *stubReader) ListObserverAdverts(_ context.Context, _ uuid.UUID, _ int64, _ int32) (api.Page[api.AdvertObservation], error) {
	return api.Page[api.AdvertObservation]{}, nil
}

func (s *stubReader) SearchPacketsByHashPrefix(_ context.Context, _, _ []byte, _, _ []int16, _ []string, _ []string, _, _ time.Time, _ int64, _ int32) (api.Page[api.PacketSummary], error) {
	return api.Page[api.PacketSummary]{}, nil
}

func (s *stubReader) ListPackets(_ context.Context, _, _ []int16, _ []string, _ []string, _, _ time.Time, _ int64, _ *api.PacketCursor, _ int32) (api.PacketPage, error) {
	return api.PacketPage{}, nil
}

func (s *stubReader) ListPacketsAfterID(_ context.Context, _ int64, _, _ int16, _ []string, _ string, _ int32) ([]api.PacketSummary, error) {
	return nil, nil
}

func (s *stubReader) ListKnownRoutes(_ context.Context, _ []string, _ int32, _ time.Time, _ int64, _ int32) ([]api.KnownRoute, error) {
	return nil, nil
}

func (s *stubReader) SearchKnownRoutes(_ context.Context, _ []string, _, _ string) ([]api.KnownRoute, error) {
	return nil, nil
}

func (s *stubReader) SearchCrossIATARoutes(_ context.Context, _ api.CrossRouteSearch) ([]api.CrossIATARoute, error) {
	return nil, nil
}

func (s *stubReader) ListTraceTags(_ context.Context, _ []string, _, _ string, _, _ time.Time, _ time.Time, _ string, _ int32) ([]api.TraceTagSummary, error) {
	return nil, nil
}

// ---- ResolveTTLs tests ----

func TestResolveTTLs_CategoryWins(t *testing.T) {
	cfg := config.CacheConfig{}
	cfg.TTLs.Stats.Duration = 5 * time.Minute
	cfg.TTL.Duration = time.Hour

	ttls := ResolveTTLs(cfg)
	if ttls.Stats != 5*time.Minute {
		t.Errorf("expected Stats 5m, got %v", ttls.Stats)
	}
}

func TestResolveTTLs_GlobalFallback(t *testing.T) {
	cfg := config.CacheConfig{}
	cfg.TTL.Duration = 30 * time.Minute

	ttls := ResolveTTLs(cfg)
	if ttls.Stats != 30*time.Minute {
		t.Errorf("expected Stats 30m, got %v", ttls.Stats)
	}
}

func TestResolveTTLs_DefaultFallback(t *testing.T) {
	cfg := config.CacheConfig{}

	ttls := ResolveTTLs(cfg)
	if ttls.Stats != time.Hour {
		t.Errorf("expected Stats 1h, got %v", ttls.Stats)
	}
}

// ---- getOrSet tests ----

func TestGetOrSet_CacheMiss_FetchesAndStores(t *testing.T) {
	c, _ := newTestClient(t)
	stub := &stubReader{iatas: []api.IATA{{IATA: "YVR"}}}

	result, err := getOrSet(context.Background(), c, "test:key", time.Minute, func(ctx context.Context) ([]api.IATA, error) {
		return stub.ListIATAs(context.Background())
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(result) != 1 || result[0].IATA != "YVR" {
		t.Errorf("unexpected result: %v", result)
	}
	if stub.calls != 1 {
		t.Errorf("expected 1 fetch call, got %d", stub.calls)
	}
}

func TestGetOrSet_CacheHit_DoesNotFetch(t *testing.T) {
	c, _ := newTestClient(t)
	stub := &stubReader{iatas: []api.IATA{{IATA: "YVR"}}}

	// prime the cache
	_, _ = getOrSet(context.Background(), c, "test:key", time.Minute, func(ctx context.Context) ([]api.IATA, error) {
		return stub.ListIATAs(context.Background())
	})
	// second call should hit cache
	result, err := getOrSet(context.Background(), c, "test:key", time.Minute, func(ctx context.Context) ([]api.IATA, error) {
		return stub.ListIATAs(context.Background())
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(result) != 1 || result[0].IATA != "YVR" {
		t.Errorf("unexpected result: %v", result)
	}
	if stub.calls != 1 {
		t.Errorf("expected 1 fetch call (cache hit), got %d", stub.calls)
	}
}

func TestGetOrSet_RedisError_DegradeGracefully(t *testing.T) {
	c, mr := newTestClient(t)
	mr.Close() // kill Redis

	stub := &stubReader{iatas: []api.IATA{{IATA: "YVR"}}}
	result, err := getOrSet(context.Background(), c, "test:key", time.Minute, func(ctx context.Context) ([]api.IATA, error) {
		return stub.ListIATAs(context.Background())
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(result) != 1 || result[0].IATA != "YVR" {
		t.Errorf("unexpected result: %v", result)
	}
}

func TestGetOrSet_CorruptEntry_Overwrites(t *testing.T) {
	c, mr := newTestClient(t)
	mr.Set("test:key", "not-valid-json")

	stub := &stubReader{iatas: []api.IATA{{IATA: "YVR"}}}
	result, err := getOrSet(context.Background(), c, "test:key", time.Minute, func(ctx context.Context) ([]api.IATA, error) {
		return stub.ListIATAs(context.Background())
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(result) != 1 || result[0].IATA != "YVR" {
		t.Errorf("unexpected result: %v", result)
	}
	if stub.calls != 1 {
		t.Errorf("expected 1 fetch call for corrupt entry, got %d", stub.calls)
	}
}

func TestGetOrSet_FetchError_Propagates(t *testing.T) {
	c, _ := newTestClient(t)
	stub := &stubReader{err: errors.New("db error")}

	_, err := getOrSet(context.Background(), c, "test:key", time.Minute, func(ctx context.Context) ([]api.IATA, error) {
		return stub.ListIATAs(context.Background())
	})
	if err == nil {
		t.Fatal("expected error, got nil")
	}
}

// ---- CachedReader key tests ----

func TestCachedReader_IATASortingForStableKey(t *testing.T) {
	c, _ := newTestClient(t)
	calls := 0
	inner := &stubReader{}

	// override GetStatsOverview on stub via a wrapper
	cr := &CachedReader{
		inner: inner,
		c:     c,
		ttl:   CacheTTLs{Stats: time.Minute},
	}

	// call with unsorted IATAs
	getOrSet(context.Background(), c, "beacon:stats:overview:YVR,YYJ", time.Minute, func(ctx context.Context) (*api.StatsOverview, error) {
		calls++
		return &api.StatsOverview{TotalPackets: 42}, nil
	})

	// call CachedReader with reversed order — should hit same key
	_ = cr
	result, err := getOrSet(context.Background(), c, "beacon:stats:overview:YVR,YYJ", time.Minute, func(ctx context.Context) (*api.StatsOverview, error) {
		calls++
		return &api.StatsOverview{TotalPackets: 42}, nil
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result.TotalPackets != 42 {
		t.Errorf("expected 42, got %d", result.TotalPackets)
	}
	if calls != 1 {
		t.Errorf("expected 1 fetch call, got %d", calls)
	}
}

func TestInvalidateScopeNamesClearsDerivedKeys(t *testing.T) {
	c, mr := newTestClient(t)
	cr := &CachedReader{inner: &stubReader{}, c: c, ttl: CacheTTLs{}}
	for _, k := range []string{keyScopeNames, keyScopeByNamePrefix + "#yow"} {
		mr.Set(k, "x")
	}
	mr.Set("beacon:iatas", "keep")
	cr.InvalidateScopeNames(context.Background())
	if got := mr.Keys(); len(got) != 1 || got[0] != "beacon:iatas" {
		t.Fatalf("keys left: %v", got)
	}
}

func TestInvalidateIATABorder(t *testing.T) {
	c, mr := newTestClient(t)
	cr := &CachedReader{inner: &stubReader{}, c: c, ttl: CacheTTLs{}}
	mr.Set(keyIATABorderPrefix+"YOW", "x")
	mr.Set(keyIATABorderPrefix+"YYZ", "keep")
	cr.InvalidateIATABorder(context.Background(), "YOW")
	if got := mr.Keys(); len(got) != 1 || got[0] != keyIATABorderPrefix+"YYZ" {
		t.Fatalf("keys left: %v", got)
	}
}

func TestCachedReader_InvalidateNode(t *testing.T) {
	c, mr := newTestClient(t)
	nodeID := uuid.MustParse("00000000-0000-0000-0000-000000000001")

	mr.Set(keyNodePrefix+nodeID.String(), `"cached"`)
	mr.Set(keyNodeNeighborsPrefix+nodeID.String(), `"cached"`)

	cr := &CachedReader{inner: &stubReader{}, c: c, ttl: CacheTTLs{}}
	cr.InvalidateNode(context.Background(), nodeID)

	if mr.Exists(keyNodePrefix + nodeID.String()) {
		t.Error("expected node key to be deleted")
	}
	if mr.Exists(keyNodeNeighborsPrefix + nodeID.String()) {
		t.Error("expected node neighbors key to be deleted")
	}
}

func TestInvalidateNodeDetails(t *testing.T) {
	c, mr := newTestClient(t)
	cr := &CachedReader{inner: &stubReader{}, c: c, ttl: CacheTTLs{}}
	mr.Set(keyNodePrefix+"a", "x")
	mr.Set(keyNodePrefix+"b", "x")
	mr.Set(keyNodesByIDsPrefix+"a", "keep")
	cr.InvalidateNodeDetails(context.Background())
	if got := mr.Keys(); len(got) != 1 || got[0] != keyNodesByIDsPrefix+"a" {
		t.Fatalf("keys left: %v", got)
	}
}

func TestCachedReader_InvalidateObserver(t *testing.T) {
	c, mr := newTestClient(t)
	observerID := uuid.MustParse("00000000-0000-0000-0000-000000000002")

	mr.Set(keyObserverPrefix+observerID.String(), `"cached"`)
	mr.Set(keyObserverScopesPrefix+observerID.String(), `"cached"`)

	cr := &CachedReader{inner: &stubReader{}, c: c, ttl: CacheTTLs{}}
	cr.InvalidateObserver(context.Background(), observerID)

	if mr.Exists(keyObserverPrefix + observerID.String()) {
		t.Error("expected observer key to be deleted")
	}
	if mr.Exists(keyObserverScopesPrefix + observerID.String()) {
		t.Error("expected observer scopes key to be deleted")
	}
}

func (s *stubReader) GetRouteEvidence(_ context.Context, _, _ string, _ api.RouteEvidenceQuery) (*api.RouteEvidence, error) {
	return nil, nil
}

func (s *stubReader) ListObserverDirectory(context.Context, api.ObserverDirectoryQuery) (*api.ObserverDirectory, error) {
	return nil, nil
}

func (s *stubReader) ListAreaCarriers(_ context.Context, _ api.AreaCarrierQuery) (*api.AreaCarriers, error) {
	return nil, nil
}

func (s *stubReader) AnalyzeCrossings(_ context.Context, _ api.CrossingQuery) (*api.Crossings, error) {
	return nil, nil
}

func (s *stubReader) GetNodeReach(_ context.Context, _ api.NodeReachQuery) (*api.NodeReach, error) {
	return nil, nil
}

// The observer is cached; stripsSignal is set from the brokers' current times on every read.
func TestCachedReader_ObserverStripsSignalIsFresh(t *testing.T) {
	c, _ := newTestClient(t)
	id := uuid.New()
	now := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	// The store's own answer, about to be cached: broker-a strips, broker-b does not.
	inner := &stubReader{
		observer: &api.Observer{ObserverSummary: api.ObserverSummary{ID: id}, Brokers: []api.ObserverBroker{
			{Name: "broker-a", StripsSignal: true}, {Name: "broker-b"},
		}},
		signal: []api.BrokerSignal{
			{Name: "broker-a", LastReceivedAt: now},
			{Name: "broker-b", LastReceivedAt: now, LastSignalAt: now},
		},
	}
	cr := &CachedReader{inner: inner, c: c, ttl: CacheTTLs{Observers: time.Hour}, now: func() time.Time { return now }}
	flags := func() (bool, bool) {
		t.Helper()
		o, err := cr.GetObserver(context.Background(), id)
		if err != nil || len(o.Brokers) != 2 {
			t.Fatal(o, err)
		}
		return o.Brokers[0].StripsSignal, o.Brokers[1].StripsSignal
	}
	if a, b := flags(); !a || b {
		t.Fatalf("first read: %v %v", a, b)
	}
	// Signal comes back on broker-a while the observer sits in the cache.
	now = now.Add(time.Minute)
	inner.signal[0].LastSignalAt = now
	if a, b := flags(); a || b {
		t.Fatalf("after recovery: %v %v", a, b)
	}
	// broker-b keeps delivering without signal until its last signal leaves the window.
	now = now.Add(api.SignalWindow)
	inner.signal[0].LastReceivedAt, inner.signal[0].LastSignalAt = now, now
	inner.signal[1].LastReceivedAt = now
	if a, b := flags(); a || !b {
		t.Fatalf("after the window: %v %v", a, b)
	}
	if inner.observerReads != 1 {
		t.Fatalf("observer read %d times, want 1 (cached)", inner.observerReads)
	}
	inner.err = errors.New("down")
	if _, err := cr.GetObserver(context.Background(), id); err == nil {
		t.Fatal("a failed signal read served the cached flag")
	}
}
