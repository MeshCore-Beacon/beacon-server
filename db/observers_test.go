// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package db

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	sqlc "github.com/MeshCore-Beacon/beacon-server/db/sqlc"
	mockdb "github.com/MeshCore-Beacon/beacon-server/db/sqlc/mock"
	"github.com/MeshCore-Beacon/beacon-server/internal/api"
	"github.com/MeshCore-Beacon/beacon-server/internal/ingest"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"go.uber.org/mock/gomock"
)

func TestUpsertObserver_NilDisplayName(t *testing.T) {
	ctrl := gomock.NewController(t)
	mock := mockdb.NewMockQuerier(ctrl)

	observerID := uuid.MustParse("00000000-0000-0000-0000-000000000001")
	pubkey := []byte{0x01, 0x02}

	mock.EXPECT().
		UpsertObserver(gomock.Any(), gomock.Cond(func(p sqlc.UpsertObserverParams) bool {
			return string(p.PublicKey) == string(pubkey) && p.Iata == "YVR" && p.IataAt.Valid
		})).
		Return(sqlc.Observer{ID: observerID, DisplayName: nil}, nil)

	store := &Store{q: mock}
	id, displayName, err := store.UpsertObserver(context.Background(), pubkey, "YVR")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if id != observerID {
		t.Errorf("expected ID %s, got %s", observerID, id)
	}
	if displayName != "" {
		t.Errorf("expected empty displayName, got %s", displayName)
	}
}

func TestUpsertObserver_WithDisplayName(t *testing.T) {
	ctrl := gomock.NewController(t)
	mock := mockdb.NewMockQuerier(ctrl)

	observerID := uuid.MustParse("00000000-0000-0000-0000-000000000001")
	pubkey := []byte{0x01, 0x02}
	name := "test-observer"

	mock.EXPECT().
		UpsertObserver(gomock.Any(), gomock.Cond(func(p sqlc.UpsertObserverParams) bool {
			return string(p.PublicKey) == string(pubkey) && p.Iata == "YVR" && p.IataAt.Valid
		})).
		Return(sqlc.Observer{ID: observerID, DisplayName: &name}, nil)

	store := &Store{q: mock}
	_, displayName, err := store.UpsertObserver(context.Background(), pubkey, "YVR")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if displayName != "test-observer" {
		t.Errorf("expected displayName test-observer, got %s", displayName)
	}
}

func TestListObservers_Pagination(t *testing.T) {
	ctrl := gomock.NewController(t)
	mock := mockdb.NewMockQuerier(ctrl)

	lastStatusAt := pgtype.Timestamptz{Time: time.UnixMilli(1700000000000), Valid: true}
	observerID := uuid.MustParse("00000000-0000-0000-0000-000000000001")

	rows := make([]sqlc.ListObserversRow, 3)
	for i := range rows {
		rows[i] = sqlc.ListObserversRow{
			ID:           observerID,
			LastStatusAt: lastStatusAt,
			LastSeen:     lastStatusAt,
		}
	}

	mock.EXPECT().
		ListObservers(gomock.Any(), gomock.Any()).
		Return(rows, nil)

	store := &Store{q: mock}
	page, err := store.ListObservers(context.Background(), []string{"YVR"}, "", "", "", "", "", 0, nil, 2)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(page.Items) != 2 {
		t.Errorf("expected 2 items, got %d", len(page.Items))
	}
	if !page.HasMore {
		t.Error("expected HasMore true")
	}
	if page.NextCursor == nil {
		t.Error("expected NextCursor to be set")
	}
}

func TestListObservers_RadioStringFormatting(t *testing.T) {
	ctrl := gomock.NewController(t)
	mock := mockdb.NewMockQuerier(ctrl)

	observerID := uuid.MustParse("00000000-0000-0000-0000-000000000001")
	freq := float32(915.0)
	sf := int16(7)
	bw := float32(125.0)

	mock.EXPECT().
		ListObservers(gomock.Any(), gomock.Any()).
		Return([]sqlc.ListObserversRow{
			{
				ID:           observerID,
				RadioFreqMhz: &freq,
				RadioSf:      &sf,
				RadioBwKhz:   &bw,
			},
		}, nil)

	store := &Store{q: mock}
	page, err := store.ListObservers(context.Background(), nil, "", "", "", "", "", 0, nil, 10)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(page.Items) != 1 {
		t.Fatalf("expected 1 item, got %d", len(page.Items))
	}
	if page.Items[0].Radio == nil {
		t.Fatal("expected Radio to be set")
	}
	if *page.Items[0].Radio != "915,125,7" {
		t.Errorf("expected Radio 915,125,7, got %s", *page.Items[0].Radio)
	}
}

func TestListObservers_NilRadioFields(t *testing.T) {
	ctrl := gomock.NewController(t)
	mock := mockdb.NewMockQuerier(ctrl)

	observerID := uuid.MustParse("00000000-0000-0000-0000-000000000001")

	mock.EXPECT().
		ListObservers(gomock.Any(), gomock.Any()).
		Return([]sqlc.ListObserversRow{
			{ID: observerID, RadioFreqMhz: nil, RadioSf: nil, RadioBwKhz: nil},
		}, nil)

	store := &Store{q: mock}
	page, err := store.ListObservers(context.Background(), nil, "", "", "", "", "", 0, nil, 10)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if page.Items[0].Radio != nil {
		t.Errorf("expected nil Radio, got %s", *page.Items[0].Radio)
	}
}

func TestListObservers_DBError(t *testing.T) {
	ctrl := gomock.NewController(t)
	mock := mockdb.NewMockQuerier(ctrl)

	mock.EXPECT().
		ListObservers(gomock.Any(), gomock.Any()).
		Return(nil, errors.New("db error"))

	store := &Store{q: mock}
	_, err := store.ListObservers(context.Background(), nil, "", "", "", "", "", 0, nil, 10)
	if err == nil {
		t.Fatal("expected error, got nil")
	}
}

func TestGetObserver_OnlineStatus(t *testing.T) {
	ctrl := gomock.NewController(t)
	mock := mockdb.NewMockQuerier(ctrl)

	observerID := uuid.MustParse("00000000-0000-0000-0000-000000000001")
	obsCount := int64(10)
	statusMetadata := []byte(`{"stats":{"noise_floor":-97}}`)

	mock.EXPECT().
		GetObserverByID(gomock.Any(), observerID).
		Return(sqlc.Observer{
			ID:               observerID,
			PublicKey:        []byte{0x01},
			ObservationCount: &obsCount,
			FirstSeen:        pgtype.Timestamptz{Time: time.Now().Add(-time.Hour), Valid: true},
			LastSeen:         pgtype.Timestamptz{Time: time.Now().Add(-time.Minute), Valid: true},
			LastStatusAt:     pgtype.Timestamptz{Time: time.Now().Add(-time.Minute), Valid: true},
			StatusMetadata:   statusMetadata,
		}, nil)

	mock.EXPECT().
		GetObserverBrokers(gomock.Any(), observerID).
		Return([]sqlc.GetObserverBrokersRow{}, nil)

	mock.EXPECT().
		GetObserverScopes(gomock.Any(), observerID).
		Return([]string{"default"}, nil)

	mock.EXPECT().
		GetObserverLastIATA(gomock.Any(), observerID).
		Return("YVR", nil)

	store := &Store{q: mock}
	observer, err := store.GetObserver(context.Background(), observerID)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if observer.Status != "online" {
		t.Errorf("expected status online, got %s", observer.Status)
	}
	if observer.IATA != "YVR" {
		t.Errorf("expected IATA YVR, got %s", observer.IATA)
	}

	out, err := json.Marshal(observer)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(out), `"statusMetadata":{"stats":{"noise_floor":-97}}`) {
		t.Fatalf("statusMetadata not an object: %s", out)
	}
}

func TestGetObserver_OfflineStatus(t *testing.T) {
	ctrl := gomock.NewController(t)
	mock := mockdb.NewMockQuerier(ctrl)

	observerID := uuid.MustParse("00000000-0000-0000-0000-000000000001")
	obsCount := int64(10)

	mock.EXPECT().
		GetObserverByID(gomock.Any(), observerID).
		Return(sqlc.Observer{
			ID:               observerID,
			PublicKey:        []byte{0x01},
			ObservationCount: &obsCount,
			FirstSeen:        pgtype.Timestamptz{Time: time.Now().Add(-time.Hour), Valid: true},
			LastSeen:         pgtype.Timestamptz{Time: time.Now().Add(-10 * time.Minute), Valid: true},
			LastStatusAt:     pgtype.Timestamptz{Time: time.Now().Add(-10 * time.Minute), Valid: true},
		}, nil)

	mock.EXPECT().
		GetObserverBrokers(gomock.Any(), observerID).
		Return([]sqlc.GetObserverBrokersRow{}, nil)

	mock.EXPECT().
		GetObserverScopes(gomock.Any(), observerID).
		Return([]string{}, nil)

	mock.EXPECT().
		GetObserverLastIATA(gomock.Any(), observerID).
		Return("YVR", nil)

	store := &Store{q: mock}
	observer, err := store.GetObserver(context.Background(), observerID)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if observer.Status != "offline" {
		t.Errorf("expected status offline, got %s", observer.Status)
	}
}

func TestGetObserver_BrokerLastPacketAtNil(t *testing.T) {
	ctrl := gomock.NewController(t)
	mock := mockdb.NewMockQuerier(ctrl)

	observerID := uuid.MustParse("00000000-0000-0000-0000-000000000001")
	obsCount := int64(10)

	mock.EXPECT().
		GetObserverByID(gomock.Any(), observerID).
		Return(sqlc.Observer{
			ID:               observerID,
			PublicKey:        []byte{0x01},
			ObservationCount: &obsCount,
			FirstSeen:        pgtype.Timestamptz{Time: time.Now().Add(-time.Hour), Valid: true},
			LastSeen:         pgtype.Timestamptz{Time: time.Now(), Valid: true},
		}, nil)

	mock.EXPECT().
		GetObserverBrokers(gomock.Any(), observerID).
		Return([]sqlc.GetObserverBrokersRow{
			{
				BrokerName:   "mqtt://test",
				LastPacketAt: pgtype.Timestamptz{Valid: false},
				LastSeen:     pgtype.Timestamptz{Time: time.Now(), Valid: true},
			},
		}, nil)

	mock.EXPECT().
		GetObserverScopes(gomock.Any(), observerID).
		Return([]string{}, nil)

	mock.EXPECT().
		GetObserverLastIATA(gomock.Any(), observerID).
		Return("YVR", nil)

	store := &Store{q: mock}
	observer, err := store.GetObserver(context.Background(), observerID)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(observer.Brokers) != 1 {
		t.Fatalf("expected 1 broker, got %d", len(observer.Brokers))
	}
	if observer.Brokers[0].LastPacketAt != 0 {
		t.Errorf("expected LastPacketAt 0 for nil, got %d", observer.Brokers[0].LastPacketAt)
	}
}

func TestGetObserver_DBError(t *testing.T) {
	ctrl := gomock.NewController(t)
	mock := mockdb.NewMockQuerier(ctrl)

	observerID := uuid.MustParse("00000000-0000-0000-0000-000000000001")

	mock.EXPECT().
		GetObserverByID(gomock.Any(), observerID).
		Return(sqlc.Observer{}, errors.New("db error"))

	store := &Store{q: mock}
	_, err := store.GetObserver(context.Background(), observerID)
	if err == nil {
		t.Fatal("expected error, got nil")
	}
}

func TestGetObserverTelemetry_Mapping(t *testing.T) {
	ctrl := gomock.NewController(t)
	mock := mockdb.NewMockQuerier(ctrl)

	observerID := uuid.MustParse("00000000-0000-0000-0000-000000000001")
	reportedAt := pgtype.Timestamptz{Time: time.UnixMilli(1700000000000), Valid: true}
	batteryMV := int32(3700)
	noiseFloor := float32(-90.0)
	uptime := int64(3600)

	mock.EXPECT().
		GetObserverTelemetry(gomock.Any(), gomock.Any()).
		Return([]sqlc.GetObserverTelemetryRow{
			{
				ReportedAt:       reportedAt,
				BatteryVoltageMv: &batteryMV,
				NoiseFloorDb:     &noiseFloor,
				UptimeSeconds:    &uptime,
			},
		}, nil)

	store := &Store{q: mock}
	result, err := store.GetObserverTelemetry(context.Background(), observerID, time.Time{}, time.Time{}, 0)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(result.Points) != 1 {
		t.Fatalf("expected 1 point, got %d", len(result.Points))
	}
	if result.Points[0].T != 1700000000000 {
		t.Errorf("expected T 1700000000000, got %d", result.Points[0].T)
	}
	if *result.Points[0].BatteryMV != 3700 {
		t.Errorf("expected BatteryMV 3700, got %d", *result.Points[0].BatteryMV)
	}
}

func TestGetObserverTelemetry_Empty(t *testing.T) {
	ctrl := gomock.NewController(t)
	mock := mockdb.NewMockQuerier(ctrl)

	observerID := uuid.MustParse("00000000-0000-0000-0000-000000000001")

	mock.EXPECT().
		GetObserverTelemetry(gomock.Any(), gomock.Any()).
		Return([]sqlc.GetObserverTelemetryRow{}, nil)

	store := &Store{q: mock}
	result, err := store.GetObserverTelemetry(context.Background(), observerID, time.Time{}, time.Time{}, 0)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(result.Points) != 0 {
		t.Errorf("expected 0 points, got %d", len(result.Points))
	}
}

// A start with no end, the only shape the API sends, reads the since-only statement; any other shape keeps the
// catch-all. Both map the same rows to the same points.
func TestGetObserverTelemetry_Dispatch(t *testing.T) {
	observerID := uuid.MustParse("00000000-0000-0000-0000-000000000001")
	since := time.Date(2026, 9, 30, 6, 0, 0, 0, time.UTC)
	until := since.Add(48 * time.Hour)
	bat, tx, rx, noise, q, dbg, rerr := int32(3700), float32(110), float32(12), float32(-91), int32(2), int32(5), int32(1)
	up := int64(13600)
	row := sqlc.GetObserverTelemetryRow{
		ID: 7, ReportedAt: pgtype.Timestamptz{Time: since.Add(time.Hour), Valid: true},
		BatteryVoltageMv: &bat, AirtimeTxSecs: &tx, AirtimeRxSecs: &rx, NoiseFloorDb: &noise,
		UptimeSeconds: &up, QueueLength: &q, DebugFlags: &dbg, ReceiveErrors: &rerr,
	}
	want := &api.ObserverTelemetry{Points: []api.ObserverTelemetryPoint{{
		T: since.Add(time.Hour).UnixMilli(), BatteryMV: &bat, AirtimeTxSecs: &tx, AirtimeRxSecs: &rx,
		NoiseFloorDB: &noise, UptimeSeconds: &up, QueueLength: &q, ReceiveErrors: &rerr,
	}}}

	cases := []struct {
		name         string
		since, until time.Time
		expect       func(m *mockdb.MockQuerier)
	}{
		{"since only", since, time.Time{}, func(m *mockdb.MockQuerier) {
			m.EXPECT().GetObserverTelemetrySince(gomock.Any(), sqlc.GetObserverTelemetrySinceParams{
				ObserverID: observerID, Since: pgtype.Timestamptz{Time: since, Valid: true}, AfterID: 7,
			}).Return([]sqlc.GetObserverTelemetrySinceRow{sqlc.GetObserverTelemetrySinceRow(row)}, nil)
		}},
		{"since and until", since, until, func(m *mockdb.MockQuerier) {
			m.EXPECT().GetObserverTelemetry(gomock.Any(), sqlc.GetObserverTelemetryParams{
				ObserverID: observerID,
				Column2:    pgtype.Timestamptz{Time: since, Valid: true},
				Column3:    pgtype.Timestamptz{Time: until, Valid: true},
				Column4:    7,
			}).Return([]sqlc.GetObserverTelemetryRow{row}, nil)
		}},
		{"until only", time.Time{}, until, func(m *mockdb.MockQuerier) {
			m.EXPECT().GetObserverTelemetry(gomock.Any(), sqlc.GetObserverTelemetryParams{
				ObserverID: observerID,
				Column3:    pgtype.Timestamptz{Time: until, Valid: true},
				Column4:    7,
			}).Return([]sqlc.GetObserverTelemetryRow{row}, nil)
		}},
		{"neither", time.Time{}, time.Time{}, func(m *mockdb.MockQuerier) {
			m.EXPECT().GetObserverTelemetry(gomock.Any(), sqlc.GetObserverTelemetryParams{
				ObserverID: observerID, Column4: 7,
			}).Return([]sqlc.GetObserverTelemetryRow{row}, nil)
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mock := mockdb.NewMockQuerier(gomock.NewController(t))
			tc.expect(mock)
			got, err := (&Store{q: mock}).GetObserverTelemetry(context.Background(), observerID, tc.since, tc.until, 7)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got, want) {
				t.Errorf("telemetry = %+v, want %+v", got, want)
			}
		})
	}
}

func TestGetObserverTelemetryBucketed_Mapping(t *testing.T) {
	ctrl := gomock.NewController(t)
	mock := mockdb.NewMockQuerier(ctrl)

	observerID := uuid.MustParse("00000000-0000-0000-0000-000000000001")
	since := time.Date(2026, 9, 30, 6, 0, 0, 0, time.UTC)
	at := func(h int) pgtype.Timestamptz {
		return pgtype.Timestamptz{Time: since.Add(time.Duration(h) * time.Hour), Valid: true}
	}
	f := func(v float32) *float32 { return &v }
	up := func(v int64) *int64 { return &v }
	bat := int32(3700)

	mock.EXPECT().
		GetObserverTelemetrySince(gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ context.Context, p sqlc.GetObserverTelemetrySinceParams) ([]sqlc.GetObserverTelemetrySinceRow, error) {
			if want := since.Add(-24 * time.Hour); !p.Since.Valid || !p.Since.Time.Equal(want) {
				t.Errorf("since = %+v, want lookback to %v", p.Since, want)
			}
			if p.ObserverID != observerID || p.AfterID != 0 {
				t.Errorf("params = %+v", p)
			}
			return []sqlc.GetObserverTelemetrySinceRow{
				{ReportedAt: at(-1), AirtimeTxSecs: f(100), UptimeSeconds: up(10000)},
				{ReportedAt: at(0), AirtimeTxSecs: f(110), UptimeSeconds: up(13600), BatteryVoltageMv: &bat},
			}, nil
		})

	store := &Store{q: mock}
	points, err := store.GetObserverTelemetryBucketed(context.Background(), observerID, since, time.Time{}, 6)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(points) != 1 {
		t.Fatalf("expected 1 point, got %d", len(points))
	}
	if points[0].T != since.UnixMilli() {
		t.Errorf("expected T %d, got %d", since.UnixMilli(), points[0].T)
	}
	if *points[0].AirtimeTxSecs != 10 || *points[0].BatteryMV != 3700 {
		t.Errorf("tx %v battery %v, want 10 3700", *points[0].AirtimeTxSecs, *points[0].BatteryMV)
	}
}

func TestListObserverAdverts_Pagination(t *testing.T) {
	ctrl := gomock.NewController(t)
	mock := mockdb.NewMockQuerier(ctrl)

	observerID := uuid.MustParse("00000000-0000-0000-0000-000000000001")
	heardAt := pgtype.Timestamptz{Time: time.UnixMilli(1700000000000), Valid: true}

	rows := make([]sqlc.ListObserverAdvertsRow, 3)
	for i := range rows {
		rows[i] = sqlc.ListObserverAdvertsRow{
			ID:      int64(i + 1),
			HeardAt: heardAt,
		}
	}

	mock.EXPECT().
		ListObserverAdverts(gomock.Any(), gomock.Any()).
		Return(rows, nil)

	store := &Store{q: mock}
	page, err := store.ListObserverAdverts(context.Background(), observerID, 0, 2)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(page.Items) != 2 {
		t.Errorf("expected 2 items, got %d", len(page.Items))
	}
	if !page.HasMore {
		t.Error("expected HasMore true")
	}
	if page.NextCursor == nil {
		t.Error("expected NextCursor to be set")
	}
}

func TestListObserverAdverts_DBError(t *testing.T) {
	ctrl := gomock.NewController(t)
	mock := mockdb.NewMockQuerier(ctrl)

	observerID := uuid.MustParse("00000000-0000-0000-0000-000000000001")

	mock.EXPECT().
		ListObserverAdverts(gomock.Any(), gomock.Any()).
		Return(nil, errors.New("db error"))

	store := &Store{q: mock}
	_, err := store.ListObserverAdverts(context.Background(), observerID, 0, 10)
	if err == nil {
		t.Fatal("expected error, got nil")
	}
}

func TestGetObserverRadio_NilFields(t *testing.T) {
	ctrl := gomock.NewController(t)
	mock := mockdb.NewMockQuerier(ctrl)

	observerID := uuid.MustParse("00000000-0000-0000-0000-000000000001")

	mock.EXPECT().
		GetObserverRadio(gomock.Any(), observerID).
		Return(sqlc.GetObserverRadioRow{}, nil)

	store := &Store{q: mock}
	settings, err := store.GetObserverRadio(context.Background(), observerID)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if settings.FreqMHz != 0 {
		t.Errorf("expected FreqMHz 0, got %f", settings.FreqMHz)
	}
	if settings.SF != 0 {
		t.Errorf("expected SF 0, got %d", settings.SF)
	}
}

func TestGetObserverRadio_WithFields(t *testing.T) {
	ctrl := gomock.NewController(t)
	mock := mockdb.NewMockQuerier(ctrl)

	observerID := uuid.MustParse("00000000-0000-0000-0000-000000000001")
	freq := float32(915.0)
	sf := int16(7)
	bw := float32(125.0)
	cr := int16(5)

	mock.EXPECT().
		GetObserverRadio(gomock.Any(), observerID).
		Return(sqlc.GetObserverRadioRow{
			RadioFreqMhz: &freq,
			RadioSf:      &sf,
			RadioBwKhz:   &bw,
			RadioCr:      &cr,
		}, nil)

	store := &Store{q: mock}
	settings, err := store.GetObserverRadio(context.Background(), observerID)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if settings.FreqMHz != 915.0 {
		t.Errorf("expected FreqMHz 915.0, got %f", settings.FreqMHz)
	}
	if settings.SF != 7 {
		t.Errorf("expected SF 7, got %d", settings.SF)
	}
	if settings.BWKHz != 125.0 {
		t.Errorf("expected BWKHz 125.0, got %f", settings.BWKHz)
	}
}

func TestAdvertRoles(t *testing.T) {
	for _, tc := range []struct {
		name string
		row  sqlc.GetAdvertRolesRow
		err  error
	}{
		{"observer", sqlc.GetAdvertRolesRow{IsObserver: true}, nil},
		{"poller", sqlc.GetAdvertRolesRow{IsPoller: true}, nil},
		{"both", sqlc.GetAdvertRolesRow{IsObserver: true, IsPoller: true}, nil},
		{"neither", sqlc.GetAdvertRolesRow{}, nil},
		{"read error", sqlc.GetAdvertRolesRow{IsObserver: true}, errors.New("unavailable")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := mockdb.NewMockQuerier(gomock.NewController(t))
			key := []byte{1, 2}
			mock.EXPECT().GetAdvertRoles(gomock.Any(), key).Return(tc.row, tc.err)
			observer, poller := (&Store{q: mock}).AdvertRoles(context.Background(), key)
			if observer != (tc.err == nil && tc.row.IsObserver) || poller != (tc.err == nil && tc.row.IsPoller) {
				t.Fatalf("got observer=%t poller=%t", observer, poller)
			}
		})
	}
}

func TestIsObserverByPubkey_Found(t *testing.T) {
	ctrl := gomock.NewController(t)
	mock := mockdb.NewMockQuerier(ctrl)

	pubkey := []byte{0x01, 0x02}

	mock.EXPECT().
		GetObserverByPubkey(gomock.Any(), pubkey).
		Return(sqlc.Observer{}, nil)

	store := &Store{q: mock}
	if !store.IsObserverByPubkey(context.Background(), pubkey) {
		t.Error("expected true for found observer")
	}
}

func TestIsObserverByPubkey_NotFound(t *testing.T) {
	ctrl := gomock.NewController(t)
	mock := mockdb.NewMockQuerier(ctrl)

	pubkey := []byte{0x01, 0x02}

	mock.EXPECT().
		GetObserverByPubkey(gomock.Any(), pubkey).
		Return(sqlc.Observer{}, errors.New("not found"))

	store := &Store{q: mock}
	if store.IsObserverByPubkey(context.Background(), pubkey) {
		t.Error("expected false for missing observer")
	}
}

func TestIsPollerByPubkey(t *testing.T) {
	for _, tc := range []struct {
		name string
		ret  bool
		err  error
		want bool
	}{
		{"found", true, nil, true},
		{"not found", false, nil, false},
		{"error", true, errors.New("boom"), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			mock := mockdb.NewMockQuerier(ctrl)
			pubkey := []byte{0x01, 0x02}
			mock.EXPECT().IsPollerKey(gomock.Any(), pubkey).Return(tc.ret, tc.err)
			store := &Store{q: mock}
			if got := store.IsPollerByPubkey(context.Background(), pubkey); got != tc.want {
				t.Errorf("IsPollerByPubkey = %v, want %v", got, tc.want)
			}
		})
	}
}

func activityObserver(sf, cr *int16, bw, freq *float32) sqlc.Observer {
	return sqlc.Observer{
		ID:           uuid.MustParse("00000000-0000-0000-0000-000000000001"),
		RadioFreqMhz: freq,
		RadioSf:      sf,
		RadioBwKhz:   bw,
		RadioCr:      cr,
	}
}

func i16(v int16) *int16     { return &v }
func f32(v float32) *float32 { return &v }

func TestGetObserverActivity_HourlyFoldNoSignal(t *testing.T) {
	ctrl := gomock.NewController(t)
	mock := mockdb.NewMockQuerier(ctrl)
	mock.EXPECT().GetObserverActivityLiveSummary(gomock.Any(), gomock.Any()).Return(sqlc.GetObserverActivityLiveSummaryRow{}, nil).AnyTimes()
	observerID := uuid.MustParse("00000000-0000-0000-0000-000000000001")

	mock.EXPECT().GetObserverByID(gomock.Any(), observerID).
		Return(activityObserver(i16(10), i16(5), f32(62.5), f32(910.525)), nil)
	mock.EXPECT().GetLatestCompleteRollupHour(gomock.Any()).Return(pgtype.Timestamptz{}, nil)
	mock.EXPECT().GetObserverActivityHourly(gomock.Any(), gomock.Any()).
		Return([]sqlc.GetObserverActivityHourlyRow{{
			Bucket:       pgtype.Timestamptz{Time: time.UnixMilli(1700000000000), Valid: true},
			Observations: 12,
			AirtimeMs:    0,
			AirtimeN:     0,
			SnrSum:       0,
			SnrN:         0,
			SnrMin:       0,
			RssiSum:      0,
			RssiN:        0,
		}}, nil)
	mock.EXPECT().GetObserverActivityHourlyPayloadTypes(gomock.Any(), gomock.Any()).
		Return([]sqlc.GetObserverActivityHourlyPayloadTypesRow{
			{PayloadType: 4, Count: 9},
			{PayloadType: -1, Count: 3},
		}, nil)

	store := &Store{q: mock}
	got, err := store.GetObserverActivity(context.Background(), observerID, 24*time.Hour, time.Hour, time.Time{})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(got.Points) != 1 {
		t.Fatalf("expected 1 point, got %d", len(got.Points))
	}
	p := got.Points[0]
	if p.T != 1700000000000 {
		t.Errorf("expected T 1700000000000, got %d", p.T)
	}
	if p.Observations != 12 {
		t.Errorf("expected 12 observations, got %d", p.Observations)
	}
	if p.AirtimeMs != nil {
		t.Errorf("expected nil AirtimeMs, got %v", *p.AirtimeMs)
	}
	if p.SNRAvg != nil || p.SNRMin != nil {
		t.Errorf("expected nil SNR fields, got %v %v", p.SNRAvg, p.SNRMin)
	}
	if p.RSSIAvg != nil {
		t.Errorf("expected nil RSSIAvg, got %v", *p.RSSIAvg)
	}
	if len(got.PayloadTypes) != 2 || got.PayloadTypes[0].PayloadType != 4 || got.PayloadTypes[0].Count != 9 || got.PayloadTypes[1].PayloadType != -1 || got.PayloadTypes[1].Count != 3 {
		t.Fatalf("expected known and unknown payloads to reconcile, got %+v", got.PayloadTypes)
	}
	if got.PayloadTypes[0].PayloadTypeName != api.PayloadTypeName(4) {
		t.Errorf("expected payload type name %q, got %q", api.PayloadTypeName(4), got.PayloadTypes[0].PayloadTypeName)
	}
	if got.Radio == nil {
		t.Fatal("expected radio")
	}
	if got.Radio.SF != 10 || got.Radio.BWKHz != 62.5 || got.Radio.CR != 5 || got.Radio.PreambleSymbols != 16 {
		t.Errorf("unexpected radio %+v", *got.Radio)
	}
	if got.Radio.FreqMHz == nil || *got.Radio.FreqMHz != 910.525 {
		t.Errorf("unexpected freq %v", got.Radio.FreqMHz)
	}
	if got.Range != "" || got.Interval != "" {
		t.Errorf("expected range/interval left for the handler, got %q %q", got.Range, got.Interval)
	}
}

func TestGetObserverActivity_HourlyFoldWeightedAverages(t *testing.T) {
	ctrl := gomock.NewController(t)
	mock := mockdb.NewMockQuerier(ctrl)
	mock.EXPECT().GetObserverActivityLiveSummary(gomock.Any(), gomock.Any()).Return(sqlc.GetObserverActivityLiveSummaryRow{}, nil).AnyTimes()
	observerID := uuid.MustParse("00000000-0000-0000-0000-000000000001")

	mock.EXPECT().GetObserverByID(gomock.Any(), observerID).
		Return(activityObserver(i16(7), i16(5), f32(250), nil), nil)
	mock.EXPECT().GetLatestCompleteRollupHour(gomock.Any()).Return(pgtype.Timestamptz{}, nil)
	mock.EXPECT().GetObserverActivityHourly(gomock.Any(), gomock.Any()).
		Return([]sqlc.GetObserverActivityHourlyRow{{
			Bucket:       pgtype.Timestamptz{Time: time.UnixMilli(1700000000000), Valid: true},
			Observations: 8,
			AirtimeMs:    123.5,
			AirtimeN:     3,
			SnrSum:       30,
			SnrN:         4,
			SnrMin:       -3.5,
			RssiSum:      -400,
			RssiN:        4,
		}}, nil)
	mock.EXPECT().GetObserverActivityHourlyPayloadTypes(gomock.Any(), gomock.Any()).
		Return([]sqlc.GetObserverActivityHourlyPayloadTypesRow{}, nil)

	store := &Store{q: mock}
	got, err := store.GetObserverActivity(context.Background(), observerID, 7*24*time.Hour, 6*time.Hour, time.Time{})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	p := got.Points[0]
	if p.AirtimeMs == nil || *p.AirtimeMs != 123.5 {
		t.Errorf("expected AirtimeMs 123.5, got %v", p.AirtimeMs)
	}
	if p.SNRAvg == nil || *p.SNRAvg != 7.5 {
		t.Errorf("expected SNRAvg 7.5, got %v", p.SNRAvg)
	}
	if p.SNRMin == nil || *p.SNRMin != -3.5 {
		t.Errorf("expected SNRMin -3.5, got %v", p.SNRMin)
	}
	if p.RSSIAvg == nil || *p.RSSIAvg != -100 {
		t.Errorf("expected RSSIAvg -100, got %v", p.RSSIAvg)
	}
	if got.PayloadTypes == nil {
		t.Error("expected non-nil PayloadTypes slice")
	}
	if got.Radio.FreqMHz != nil {
		t.Errorf("expected nil freq, got %v", *got.Radio.FreqMHz)
	}
	if got.Radio.PreambleSymbols != 32 {
		t.Errorf("expected 32 preamble symbols at SF7, got %d", got.Radio.PreambleSymbols)
	}
}

func TestGetObserverActivity_RawPath(t *testing.T) {
	ctrl := gomock.NewController(t)
	mock := mockdb.NewMockQuerier(ctrl)
	mock.EXPECT().GetObserverActivityLiveSummary(gomock.Any(), gomock.Any()).Return(sqlc.GetObserverActivityLiveSummaryRow{}, nil).AnyTimes()
	observerID := uuid.MustParse("00000000-0000-0000-0000-000000000001")

	mock.EXPECT().GetObserverByID(gomock.Any(), observerID).
		Return(activityObserver(i16(10), i16(5), f32(62.5), nil), nil)
	mock.EXPECT().GetObserverActivityRaw(gomock.Any(), gomock.Any()).
		Return([]sqlc.GetObserverActivityRawRow{{
			Bucket:       pgtype.Timestamptz{Time: time.UnixMilli(1700000000000), Valid: true},
			PayloadType:  i16(1),
			Observations: 5,
			AirtimeSum:   50,
			AirtimeN:     5,
			SnrSum:       8.5,
			SnrMin:       1.5,
			SnrN:         2,
			RssiSum:      -191,
			RssiN:        0,
		}}, nil)

	store := &Store{q: mock}
	got, err := store.GetObserverActivity(context.Background(), observerID, 6*time.Hour, 15*time.Minute, time.Time{})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	p := got.Points[0]
	if p.Observations != 5 {
		t.Errorf("expected 5 observations, got %d", p.Observations)
	}
	if p.AirtimeMs == nil || *p.AirtimeMs != 50 {
		t.Errorf("expected AirtimeMs 50, got %v", p.AirtimeMs)
	}
	if p.SNRAvg == nil || *p.SNRAvg != 4.25 {
		t.Errorf("expected SNRAvg 4.25, got %v", p.SNRAvg)
	}
	if p.SNRMin == nil || *p.SNRMin != 1.5 {
		t.Errorf("expected SNRMin 1.5, got %v", p.SNRMin)
	}
	if p.RSSIAvg != nil {
		t.Errorf("expected nil RSSIAvg with rssi_n 0, got %v", *p.RSSIAvg)
	}
	if len(got.PayloadTypes) != 1 || got.PayloadTypes[0].Count != 5 {
		t.Errorf("unexpected payload types %+v", got.PayloadTypes)
	}
}

func TestGetObserverActivity_RawFoldNoSignal(t *testing.T) {
	ctrl := gomock.NewController(t)
	mock := mockdb.NewMockQuerier(ctrl)
	mock.EXPECT().GetObserverActivityLiveSummary(gomock.Any(), gomock.Any()).Return(sqlc.GetObserverActivityLiveSummaryRow{}, nil).AnyTimes()
	observerID := uuid.MustParse("00000000-0000-0000-0000-000000000001")

	mock.EXPECT().GetObserverByID(gomock.Any(), observerID).
		Return(activityObserver(i16(10), i16(5), f32(62.5), nil), nil)
	mock.EXPECT().GetObserverActivityRaw(gomock.Any(), gomock.Any()).
		Return([]sqlc.GetObserverActivityRawRow{{
			Bucket:       pgtype.Timestamptz{Time: time.UnixMilli(1700000000000), Valid: true},
			Observations: 7,
		}}, nil)

	store := &Store{q: mock}
	got, err := store.GetObserverActivity(context.Background(), observerID, 6*time.Hour, 15*time.Minute, time.Time{})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	p := got.Points[0]
	if p.Observations != 7 {
		t.Errorf("expected 7 observations, got %d", p.Observations)
	}
	if p.AirtimeMs != nil {
		t.Errorf("expected nil AirtimeMs with airtime_n 0, got %v", *p.AirtimeMs)
	}
	if p.SNRAvg != nil || p.SNRMin != nil {
		t.Errorf("expected nil SNR fields with snr_n 0, got %v %v", p.SNRAvg, p.SNRMin)
	}
	if p.RSSIAvg != nil {
		t.Errorf("expected nil RSSIAvg with rssi_n 0, got %v", *p.RSSIAvg)
	}
}

func TestGetObserverActivity_RawPathEmpty(t *testing.T) {
	ctrl := gomock.NewController(t)
	mock := mockdb.NewMockQuerier(ctrl)
	mock.EXPECT().GetObserverActivityLiveSummary(gomock.Any(), gomock.Any()).Return(sqlc.GetObserverActivityLiveSummaryRow{}, nil).AnyTimes()
	observerID := uuid.MustParse("00000000-0000-0000-0000-000000000001")

	mock.EXPECT().GetObserverByID(gomock.Any(), observerID).
		Return(activityObserver(i16(10), i16(5), f32(62.5), nil), nil)
	mock.EXPECT().GetObserverActivityRaw(gomock.Any(), gomock.Any()).
		Return([]sqlc.GetObserverActivityRawRow{}, nil)

	store := &Store{q: mock}
	got, err := store.GetObserverActivity(context.Background(), observerID, 6*time.Hour, 15*time.Minute, time.Time{})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got.Points == nil || len(got.Points) != 0 {
		t.Errorf("expected empty non-nil points, got %#v", got.Points)
	}
	if got.PayloadTypes == nil || len(got.PayloadTypes) != 0 {
		t.Errorf("expected empty non-nil payload types, got %#v", got.PayloadTypes)
	}
}

func TestGetObserverActivity_HourlyPathAtOneHour(t *testing.T) {
	ctrl := gomock.NewController(t)
	mock := mockdb.NewMockQuerier(ctrl)
	mock.EXPECT().GetObserverActivityLiveSummary(gomock.Any(), gomock.Any()).Return(sqlc.GetObserverActivityLiveSummaryRow{}, nil).AnyTimes()
	observerID := uuid.MustParse("00000000-0000-0000-0000-000000000001")

	mock.EXPECT().GetObserverByID(gomock.Any(), observerID).
		Return(activityObserver(i16(10), i16(5), f32(62.5), nil), nil)
	mock.EXPECT().GetLatestCompleteRollupHour(gomock.Any()).Return(pgtype.Timestamptz{}, nil)
	mock.EXPECT().GetObserverActivityHourly(gomock.Any(), gomock.Any()).
		Return([]sqlc.GetObserverActivityHourlyRow{}, nil)
	mock.EXPECT().GetObserverActivityHourlyPayloadTypes(gomock.Any(), gomock.Any()).
		Return([]sqlc.GetObserverActivityHourlyPayloadTypesRow{}, nil)

	store := &Store{q: mock}
	got, err := store.GetObserverActivity(context.Background(), observerID, 24*time.Hour, time.Hour, time.Time{})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got.Points == nil || len(got.Points) != 0 {
		t.Errorf("expected empty non-nil points, got %#v", got.Points)
	}
}

func TestGetObserverActivity_UnknownObserver(t *testing.T) {
	ctrl := gomock.NewController(t)
	mock := mockdb.NewMockQuerier(ctrl)
	mock.EXPECT().GetObserverActivityLiveSummary(gomock.Any(), gomock.Any()).Return(sqlc.GetObserverActivityLiveSummaryRow{}, nil).AnyTimes()
	observerID := uuid.MustParse("00000000-0000-0000-0000-000000000002")

	mock.EXPECT().GetObserverByID(gomock.Any(), observerID).
		Return(sqlc.Observer{}, pgx.ErrNoRows)

	store := &Store{q: mock}
	got, err := store.GetObserverActivity(context.Background(), observerID, time.Hour, time.Hour, time.Time{})
	if !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("expected pgx.ErrNoRows, got %v", err)
	}
	if got != nil {
		t.Errorf("expected nil result, got %+v", got)
	}
}

func TestGetObserverActivity_RadioNilWhenIncomplete(t *testing.T) {
	cases := []struct {
		name   string
		sf, cr *int16
		bw     *float32
	}{
		{name: "sf nil", sf: nil, cr: i16(5), bw: f32(62.5)},
		{name: "sf zero", sf: i16(0), cr: i16(5), bw: f32(62.5)},
		{name: "sf below lora range", sf: i16(6), cr: i16(5), bw: f32(62.5)},
		{name: "sf above lora range", sf: i16(13), cr: i16(5), bw: f32(62.5)},
		{name: "bw zero", sf: i16(10), cr: i16(5), bw: f32(0)},
		{name: "cr nil", sf: i16(10), cr: nil, bw: f32(62.5)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			mock := mockdb.NewMockQuerier(ctrl)
			mock.EXPECT().GetObserverActivityLiveSummary(gomock.Any(), gomock.Any()).Return(sqlc.GetObserverActivityLiveSummaryRow{}, nil).AnyTimes()
			observerID := uuid.MustParse("00000000-0000-0000-0000-000000000001")

			mock.EXPECT().GetObserverByID(gomock.Any(), observerID).
				Return(activityObserver(tc.sf, tc.cr, tc.bw, nil), nil)
			mock.EXPECT().GetLatestCompleteRollupHour(gomock.Any()).Return(pgtype.Timestamptz{}, nil)
			mock.EXPECT().GetObserverActivityHourly(gomock.Any(), gomock.Any()).
				Return([]sqlc.GetObserverActivityHourlyRow{}, nil)
			mock.EXPECT().GetObserverActivityHourlyPayloadTypes(gomock.Any(), gomock.Any()).
				Return([]sqlc.GetObserverActivityHourlyPayloadTypesRow{}, nil)

			store := &Store{q: mock}
			got, err := store.GetObserverActivity(context.Background(), observerID, 24*time.Hour, time.Hour, time.Time{})
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got.Radio != nil {
				t.Errorf("expected nil radio, got %+v", *got.Radio)
			}
		})
	}
}

func TestGetObserverActivity_SinceAlignedToInterval(t *testing.T) {
	ctrl := gomock.NewController(t)
	mock := mockdb.NewMockQuerier(ctrl)
	mock.EXPECT().GetObserverActivityLiveSummary(gomock.Any(), gomock.Any()).Return(sqlc.GetObserverActivityLiveSummaryRow{}, nil).AnyTimes()
	observerID := uuid.MustParse("00000000-0000-0000-0000-000000000001")
	window, interval := 24*time.Hour, 6*time.Hour

	var gotSince time.Time
	var gotInterval pgtype.Interval
	mock.EXPECT().GetObserverByID(gomock.Any(), observerID).
		Return(activityObserver(i16(10), i16(5), f32(62.5), nil), nil)
	mock.EXPECT().GetLatestCompleteRollupHour(gomock.Any()).Return(pgtype.Timestamptz{}, nil)
	mock.EXPECT().GetObserverActivityHourly(gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ context.Context, arg sqlc.GetObserverActivityHourlyParams) ([]sqlc.GetObserverActivityHourlyRow, error) {
			gotSince, gotInterval = arg.Column2.Time, arg.Column3
			return nil, nil
		})
	mock.EXPECT().GetObserverActivityHourlyPayloadTypes(gomock.Any(), gomock.Any()).
		Return([]sqlc.GetObserverActivityHourlyPayloadTypesRow{}, nil)

	before := time.Now().UTC().Truncate(interval).Add(-window)
	store := &Store{q: mock}
	if _, err := store.GetObserverActivity(context.Background(), observerID, window, interval, time.Time{}); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	after := time.Now().UTC().Truncate(interval).Add(-window)

	if gotSince.UnixNano()%int64(interval) != 0 {
		t.Errorf("since %s is not aligned to %s", gotSince, interval)
	}
	if gotSince.Before(before) {
		t.Errorf("since %s is before the window start %s", gotSince, before)
	}
	if gotSince.After(after.Add(interval)) {
		t.Errorf("since %s is more than one interval past the window start %s", gotSince, after)
	}
	if !gotInterval.Valid || gotInterval.Microseconds != interval.Microseconds() {
		t.Errorf("expected interval %d us, got %+v", interval.Microseconds(), gotInterval)
	}
}

// Page 1 starts at infinity, a numeric cursor pairs its millisecond with the nil uuid, and a pageCursor sends its
// exact pair, winning over a numeric cursor sent alongside.
func TestListObservers_CursorParams(t *testing.T) {
	const legacy = int64(1792442625019)
	pc := &api.ObserverCursor{LastSeen: time.UnixMicro(1792442625019123).UTC(), ID: uuid.MustParse("0b0b0b0b-0000-0000-0000-000000000001")}
	for _, tc := range []struct {
		name   string
		cursor int64
		pc     *api.ObserverCursor
		ts     pgtype.Timestamptz
		id     uuid.UUID
	}{
		{"page 1", 0, nil, pgtype.Timestamptz{InfinityModifier: pgtype.Infinity, Valid: true}, uuid.Nil},
		{"negative cursor", -5, nil, pgtype.Timestamptz{InfinityModifier: pgtype.Infinity, Valid: true}, uuid.Nil},
		{"legacy cursor", legacy, nil, pgtype.Timestamptz{Time: time.UnixMilli(legacy), Valid: true}, uuid.Nil},
		{"pageCursor", 0, pc, pgtype.Timestamptz{Time: pc.LastSeen, Valid: true}, pc.ID},
		{"pageCursor wins", legacy, pc, pgtype.Timestamptz{Time: pc.LastSeen, Valid: true}, pc.ID},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			mock := mockdb.NewMockQuerier(ctrl)
			mock.EXPECT().
				ListObservers(gomock.Any(), gomock.Eq(sqlc.ListObserversParams{
					Column1: []string{"YVR"}, Column2: "repeater", Column3: "b1", Column4: "online", Column5: "n",
					Column6: tc.ts, Limit: 6, Column8: "#test", Column9: tc.id,
				})).
				Return(nil, nil)
			store := &Store{q: mock}
			page, err := store.ListObservers(context.Background(), []string{"YVR"}, "repeater", "b1", "online", "n", "#test", tc.cursor, tc.pc, 5)
			if err != nil {
				t.Fatal(err)
			}
			if page.Items == nil || page.HasMore || page.NextCursor != nil || page.NextPageCursor != nil {
				t.Fatalf("empty page: %+v", page)
			}
		})
	}
}

// Both cursors come from the last row's last_seen, also when its last_status_at is NULL.
func TestListObservers_NextCursorFromLastSeen(t *testing.T) {
	rows := []sqlc.ListObserversRow{
		{ID: uuid.MustParse("00000000-0000-0000-0000-000000000001"), LastSeen: pgtype.Timestamptz{Time: time.UnixMicro(1792442625019123).UTC(), Valid: true},
			LastStatusAt: pgtype.Timestamptz{Time: time.UnixMilli(1700000000000), Valid: true}},
		{ID: uuid.MustParse("00000000-0000-0000-0000-000000000002"), LastSeen: pgtype.Timestamptz{Time: time.UnixMicro(1792442625018456).UTC(), Valid: true}},
		{ID: uuid.MustParse("00000000-0000-0000-0000-000000000003"), LastSeen: pgtype.Timestamptz{Time: time.UnixMicro(1792442625017000).UTC(), Valid: true}},
	}
	for _, limit := range []int32{1, 2} {
		ctrl := gomock.NewController(t)
		mock := mockdb.NewMockQuerier(ctrl)
		mock.EXPECT().ListObservers(gomock.Any(), gomock.Any()).Return(rows[:limit+1], nil)
		store := &Store{q: mock}
		page, err := store.ListObservers(context.Background(), nil, "", "", "", "", "", 0, nil, limit)
		if err != nil {
			t.Fatal(err)
		}
		last := rows[limit-1]
		want := api.ObserverCursor{LastSeen: last.LastSeen.Time, ID: last.ID}.String()
		if !page.HasMore || page.NextCursor == nil || *page.NextCursor != last.LastSeen.Time.UnixMilli() ||
			page.NextPageCursor == nil || *page.NextPageCursor != want {
			t.Fatalf("limit %d: hasMore=%t nextCursor=%v nextPageCursor=%v, want %s", limit, page.HasMore, page.NextCursor, page.NextPageCursor, want)
		}
	}
}

func TestObserverStatusOmitsUnknownSettings(t *testing.T) {
	q := mockdb.NewMockQuerier(gomock.NewController(t))
	q.EXPECT().UpdateObserverStatus(gomock.Any(), gomock.Cond(func(p sqlc.UpdateObserverStatusParams) bool {
		return p.SoftwareVersion == nil && p.HardwareModel == nil && p.FirmwareVersion == nil && p.FirmwareBuild == nil &&
			p.RadioFreqMhz == nil && p.RadioSf == nil && p.RadioBwKhz == nil && p.RadioCr == nil
	})).Return(uuid.Nil, nil)
	if _, err := (&Store{q: q}).UpdateObserverStatus(context.Background(), ingest.UpdateObserverStatusParams{}); err != nil {
		t.Fatal(err)
	}
}

func TestObserverPartialStatusPostgres(t *testing.T) {
	ctx, tx := retentionTx(t)
	applyBaseline(t, ctx, tx)
	store := &Store{q: sqlc.New(tx)}
	key := []byte(strings.Repeat("a", 32))
	id, _, err := store.UpsertObserver(ctx, key, "")
	if err != nil {
		t.Fatal(err)
	}
	update := func(p ingest.UpdateObserverStatusParams) {
		t.Helper()
		p.PublicKey = key
		p.StatusMetadata = json.RawMessage("{}")
		if _, err := store.UpdateObserverStatus(ctx, p); err != nil {
			t.Fatal(err)
		}
	}
	update(ingest.UpdateObserverStatusParams{
		SoftwareVersion: "v1", HardwareModel: "board", FirmwareVersion: "fw", FirmwareBuild: "build",
		RadioFreqMHz: 910.5, RadioBWKHz: 62.5, RadioSF: 7, RadioCR: 5,
	})
	update(ingest.UpdateObserverStatusParams{SoftwareVersion: "v2"})
	radio, err := store.GetObserverRadio(ctx, id)
	if err != nil || radio.FreqMHz != 910.5 || radio.BWKHz != 62.5 || radio.SF != 7 || radio.CR != 5 {
		t.Fatalf("lost radio after partial update: %+v, %v", radio, err)
	}
	var software, hardware, firmware, build string
	err = tx.QueryRow(ctx, "SELECT software_version,hardware_model,firmware_version,firmware_build FROM observers WHERE id=$1", id).Scan(&software, &hardware, &firmware, &build)
	if err != nil || software != "v2" || hardware != "board" || firmware != "fw" || build != "build" {
		t.Fatalf("unexpected versions %q %q %q %q: %v", software, hardware, firmware, build, err)
	}
	// Do not combine a newly reported partial preset with the previous one.
	update(ingest.UpdateObserverStatusParams{RadioFreqMHz: 915})
	radio, err = store.GetObserverRadio(ctx, id)
	if err != nil || radio.FreqMHz != 915 || radio.BWKHz != 0 || radio.SF != 0 || radio.CR != 0 {
		t.Fatalf("mixed radio settings: %+v, %v", radio, err)
	}
}
