// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package db

import (
	"cmp"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"slices"
	"time"

	sqlc "github.com/MeshCore-Beacon/beacon-server/db/sqlc"
	"github.com/MeshCore-Beacon/beacon-server/internal/api"
	"github.com/MeshCore-Beacon/beacon-server/internal/ingest"
	"github.com/MeshCore-Beacon/beacon-server/internal/lora"
	"github.com/MeshCore-Beacon/beacon-server/internal/obscount"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

func (s *Store) UpsertObserver(ctx context.Context, pubkey []byte, iata string) (uuid.UUID, string, error) {
	row, err := s.q.UpsertObserver(ctx, sqlc.UpsertObserverParams{PublicKey: pubkey, Iata: iata, IataAt: ts(time.Now())})
	if err != nil {
		return uuid.Nil, "", err
	}
	displayName := ""
	if row.DisplayName != nil {
		displayName = *row.DisplayName
	}
	return row.ID, displayName, err
}

// listObserversParams builds the statement's arguments for one ListObservers request.
func listObserversParams(iatas []string, observerType, broker, status, name, scope string, cursor int64, pageCursor *api.ObserverCursor, limit int32) sqlc.ListObserversParams {
	var (
		at *time.Time
		id uuid.UUID
	)
	if pageCursor != nil {
		at, id = &pageCursor.LastSeen, pageCursor.ID
	}
	cursorTS, cursorID := uuidKeysetCursor(cursor, at, id)
	return sqlc.ListObserversParams{
		Column1: iatas,
		Column2: observerType,
		Column3: broker,
		Column4: status,
		Column5: name,
		Column6: cursorTS,
		Limit:   limit + 1,
		Column8: scope,
		Column9: cursorID,
	}
}

func (s *Store) ListObservers(ctx context.Context, iatas []string, observerType, broker, status, name, scope string, cursor int64, pageCursor *api.ObserverCursor, limit int32) (api.ObserverPage, error) {
	params := listObserversParams(iatas, observerType, broker, status, name, scope, cursor, pageCursor, limit)
	rows, err := s.q.ListObservers(ctx, params)
	if err != nil {
		return api.ObserverPage{}, err
	}
	hasMore := len(rows) > int(limit)
	if hasMore {
		rows = rows[:limit]
	}
	items := make([]api.ObserverSummary, 0, len(rows))
	for _, v := range rows {
		observer := api.ObserverSummary{
			ID:     v.ID,
			IATA:   v.Iata,
			Status: v.Status,
			Scopes: v.Scopes,
		}
		if v.RadioFreqMhz != nil && v.RadioSf != nil && v.RadioBwKhz != nil {
			s := fmt.Sprintf("%g,%g,%d", *v.RadioFreqMhz, *v.RadioBwKhz, *v.RadioSf)
			observer.Radio = &s
		}
		if v.DisplayName != nil {
			observer.DisplayName = v.DisplayName
		}
		if v.ObserverType != nil {
			observer.ObserverType = v.ObserverType
		}
		items = append(items, observer)
	}
	page := api.ObserverPage{Page: api.Page[api.ObserverSummary]{Items: items, HasMore: hasMore}}
	if hasMore && len(rows) > 0 {
		// Both cursors follow the ORDER BY column, last_seen.
		last := rows[len(rows)-1]
		ms := last.LastSeen.Time.UnixMilli()
		next := api.ObserverCursor{LastSeen: last.LastSeen.Time, ID: last.ID}.String()
		page.NextCursor = &ms
		page.NextPageCursor = &next
	}
	return page, nil
}

func (s *Store) GetObserver(ctx context.Context, observerID uuid.UUID) (*api.Observer, error) {
	obs, err := s.q.GetObserverByID(ctx, observerID)
	if err != nil {
		return nil, err
	}
	brokerRows, err := s.q.GetObserverBrokers(ctx, observerID)
	if err != nil {
		return nil, err
	}
	observer := api.Observer{
		ObserverSummary: api.ObserverSummary{
			ID:           obs.ID,
			DisplayName:  obs.DisplayName,
			ObserverType: obs.ObserverType,
			Status:       "offline",
		},
		PublicKey:        hex.EncodeToString(obs.PublicKey),
		SoftwareVersion:  obs.SoftwareVersion,
		HardwareModel:    obs.HardwareModel,
		FirmwareVersion:  obs.FirmwareVersion,
		FirmwareBuild:    obs.FirmwareBuild,
		RadioFreqMHz:     obs.RadioFreqMhz,
		RadioSF:          obs.RadioSf,
		RadioBWKHz:       obs.RadioBwKhz,
		RadioCR:          obs.RadioCr,
		BatteryLevel:     obs.BatteryLevel,
		UptimeSeconds:    obs.UptimeSeconds,
		StatusMetadata:   json.RawMessage(obs.StatusMetadata),
		FirstSeen:        obs.FirstSeen.Time.UnixMilli(),
		LastSeen:         obs.LastSeen.Time.UnixMilli(),
		ObservationCount: *obs.ObservationCount,
	}
	scopes, err := s.GetObserverScopes(ctx, observerID)
	if err != nil {
		slog.Error(fmt.Sprintf("store: GetObserverScopes failed for %s", observerID), "component", "db", "error", err)
		scopes = []string{}
	}
	observer.Scopes = scopes
	brokers := make([]api.ObserverBroker, 0, len(brokerRows))
	signal := make([]api.BrokerSignal, 0, len(brokerRows))
	for _, v := range brokerRows {
		var lastPacketAt int64
		if v.LastPacketAt.Valid {
			lastPacketAt = v.LastPacketAt.Time.UnixMilli()
		}
		brokers = append(brokers, api.ObserverBroker{
			Name:         v.BrokerName,
			LastPacketAt: lastPacketAt,
			LastSeenAt:   v.LastSeen.Time.UnixMilli(),
		})
		signal = append(signal, brokerSignal(v.BrokerName, v.LastRxAt, v.LastSignalAt))
	}
	observer.Brokers = brokers
	observer = *observer.WithBrokerSignal(signal, time.Now())
	if (obs.LastStatusAt.Valid && time.Since(obs.LastStatusAt.Time) < 5*time.Minute) ||
		(obs.LastSeen.Valid && time.Since(obs.LastSeen.Time) < 5*time.Minute) {
		observer.Status = "online"
	}
	var lastStatusAt *int64
	if obs.LastStatusAt.Valid {
		ms := obs.LastStatusAt.Time.UnixMilli()
		lastStatusAt = &ms
	}
	observer.LastStatusAt = lastStatusAt
	observer.IATA, _ = s.GetObserverLastIATA(ctx, observerID)
	return &observer, nil
}

func (s *Store) InsertObserverTelemetry(ctx context.Context, observerID uuid.UUID, reportedAt time.Time, batteryMV *int32, txAirSecs, rxAirSecs *float32, noiseFloor float32, uptimeSeconds int64, queueLen, debugFlags, recvErrors *int32, statusSite *string) error {
	return s.q.InsertObserverTelemetry(ctx, sqlc.InsertObserverTelemetryParams{
		ObserverID:       observerID,
		ReportedAt:       pgtype.Timestamptz{Time: reportedAt, Valid: true},
		BatteryVoltageMv: batteryMV,
		AirtimeTxSecs:    txAirSecs,
		AirtimeRxSecs:    rxAirSecs,
		NoiseFloorDb:     &noiseFloor,
		UptimeSeconds:    &uptimeSeconds,
		QueueLength:      queueLen,
		DebugFlags:       debugFlags,
		ReceiveErrors:    recvErrors,
		StatusSite:       statusSite,
	})
}

// GetObserverTelemetry reads a start with no end, the shape the API sends, through the since-only statement; every
// other shape takes the catch-all. Both return the same rows: ids start at 1, so id > afterID equals the catch-all's
// afterID = 0 escape for every afterID <= 0.
func (s *Store) GetObserverTelemetry(ctx context.Context, observerID uuid.UUID, since, until time.Time, afterID int64) (*api.ObserverTelemetry, error) {
	var rows []sqlc.GetObserverTelemetryRow
	if !since.IsZero() && until.IsZero() {
		sinceRows, err := s.q.GetObserverTelemetrySince(ctx, sqlc.GetObserverTelemetrySinceParams{
			ObserverID: observerID,
			Since:      pgtype.Timestamptz{Time: since, Valid: true},
			AfterID:    afterID,
		})
		if err != nil {
			return nil, err
		}
		rows = make([]sqlc.GetObserverTelemetryRow, len(sinceRows))
		for i, r := range sinceRows {
			rows[i] = sqlc.GetObserverTelemetryRow(r)
		}
	} else {
		var err error
		rows, err = s.q.GetObserverTelemetry(ctx, sqlc.GetObserverTelemetryParams{
			ObserverID: observerID,
			Column2:    pgtype.Timestamptz{Time: since, Valid: !since.IsZero()},
			Column3:    pgtype.Timestamptz{Time: until, Valid: !until.IsZero()},
			Column4:    afterID,
		})
		if err != nil {
			return nil, err
		}
	}
	points := make([]api.ObserverTelemetryPoint, 0, len(rows))
	for _, v := range rows {
		points = append(points, api.ObserverTelemetryPoint{
			T:             v.ReportedAt.Time.UnixMilli(),
			BatteryMV:     v.BatteryVoltageMv,
			AirtimeTxSecs: v.AirtimeTxSecs,
			AirtimeRxSecs: v.AirtimeRxSecs,
			NoiseFloorDB:  v.NoiseFloorDb,
			UptimeSeconds: v.UptimeSeconds,
			QueueLength:   v.QueueLength,
			ReceiveErrors: v.ReceiveErrors,
		})
	}
	return &api.ObserverTelemetry{Points: points}, nil
}

// GetObserverTelemetryBucketed reads a day before since so the first bucket's counter increments have a baseline.
func (s *Store) GetObserverTelemetryBucketed(ctx context.Context, observerID uuid.UUID, since, until time.Time, bucketHours int32) ([]api.ObserverTelemetryPoint, error) {
	from := since
	if !from.IsZero() {
		from = from.Add(-24 * time.Hour)
	}
	raw, err := s.GetObserverTelemetry(ctx, observerID, from, until, 0)
	if err != nil {
		return nil, err
	}
	return api.BucketTelemetry(raw.Points, since, time.Duration(bucketHours)*time.Hour), nil
}

// activityRawTail caps how far back hourly activity reads raw rows for hours not yet rolled.
// Cleanup holds raw rows for unrolled hours up to the same 24h (background rawHoldbackCap).
const activityRawTail = 24 * time.Hour

// GetObserverActivity returns bucketed heard-activity for an observer over the trailing window.
// Buckets of an hour or coarser come from the hourly rollup plus raw rows for the unrolled tail;
// anything finer reads observations directly.
// Range and Interval are left empty for the handler to fill.
func (s *Store) GetObserverActivity(ctx context.Context, observerID uuid.UUID, window, interval time.Duration, until time.Time) (*api.ObserverActivity, error) {
	obs, err := s.q.GetObserverByID(ctx, observerID)
	if err != nil {
		return nil, err
	}
	now := time.Now().UTC()
	if until.IsZero() {
		until = now
	} else {
		until = until.UTC().Truncate(interval)
	}
	since := until.Add(-window)
	if !since.Equal(since.Truncate(interval)) {
		since = since.Truncate(interval).Add(interval)
	}
	activity := &api.ObserverActivity{WindowStart: since.UnixMilli(), WindowEnd: until.UnixMilli(), GeneratedAt: now.UnixMilli(), Source: "raw", Summary: &api.ObserverActivitySummary{}}
	if interval >= time.Hour {
		activity.Source = "hourly"
	}
	live, err := s.q.GetObserverActivityLiveSummary(ctx, sqlc.GetObserverActivityLiveSummaryParams{
		ObserverID: observerID, GeneratedAt: pgtype.Timestamptz{Time: now, Valid: true},
		HourStart: pgtype.Timestamptz{Time: now.Truncate(time.Hour).Add(-time.Hour), Valid: true}, HourEnd: pgtype.Timestamptz{Time: now.Truncate(time.Hour), Valid: true}})
	if err != nil {
		return nil, err
	}
	activity.Summary.LastCompleteHour = live.LastCompleteHour
	if live.LatestRecordedAt.Valid {
		v := live.LatestRecordedAt.Time.UnixMilli()
		activity.Summary.LatestRecordedAt = &v
	}
	activity.Summary.LastCompleteHourStart = now.Truncate(time.Hour).Add(-time.Hour).UnixMilli()
	activity.Summary.LastCompleteHourEnd = now.Truncate(time.Hour).UnixMilli()
	// radio is non-nil only when airtime is actually costable, so radio != null implies costed buckets
	if obs.RadioSf != nil && obs.RadioBwKhz != nil && obs.RadioCr != nil &&
		*obs.RadioSf >= 7 && *obs.RadioSf <= 12 && *obs.RadioBwKhz > 0 && *obs.RadioCr > 0 {
		activity.Radio = &api.ObserverActivityRadio{
			FreqMHz:         obs.RadioFreqMhz,
			SF:              *obs.RadioSf,
			BWKHz:           *obs.RadioBwKhz,
			CR:              *obs.RadioCr,
			PreambleSymbols: lora.PreambleSymbols(int(*obs.RadioSf)),
		}
	}
	sinceTS := pgtype.Timestamptz{Time: since, Valid: true}
	binWidth := pgtype.Interval{Microseconds: interval.Microseconds(), Valid: true}

	if interval >= time.Hour {
		// Unrolled hours read raw rows from the rollup watermark, at most activityRawTail back.
		watermark, err := s.q.GetLatestCompleteRollupHour(ctx)
		if err != nil {
			return nil, err
		}
		tailStart := until.Add(-activityRawTail)
		if watermark.Valid {
			rolledUntil := watermark.Time.Add(time.Hour)
			activity.RolledUntil = new(rolledUntil.UnixMilli())
			if rolledUntil.After(tailStart) {
				tailStart = rolledUntil
			}
		}
		activity.RawFrom = new(tailStart.UnixMilli())
		tailStartTS := pgtype.Timestamptz{Time: tailStart, Valid: true}
		rows, err := s.q.GetObserverActivityHourly(ctx, sqlc.GetObserverActivityHourlyParams{
			ObserverID: observerID,
			Column2:    sinceTS,
			Column3:    binWidth,
			TailStart:  tailStartTS,
			Until:      pgtype.Timestamptz{Time: until, Valid: true},
		})
		if err != nil {
			return nil, err
		}
		activity.Points = make([]api.ObserverActivityPoint, 0, len(rows))
		for _, r := range rows {
			p := api.ObserverActivityPoint{T: r.Bucket.Time.UnixMilli(), Observations: r.Observations}
			activity.Summary.RecordedPackets += r.Observations
			if r.AirtimeN > 0 {
				airtime := r.AirtimeMs
				p.AirtimeMs = &airtime
			}
			if r.SnrN > 0 {
				avg := r.SnrSum / float32(r.SnrN)
				min := r.SnrMin
				if !math.IsNaN(float64(avg)) && !math.IsInf(float64(avg), 0) {
					p.SNRAvg = &avg
				}
				if !math.IsNaN(float64(min)) && !math.IsInf(float64(min), 0) {
					p.SNRMin = &min
				}
			}
			if r.RssiN > 0 {
				avg := float32(r.RssiSum) / float32(r.RssiN)
				p.RSSIAvg = &avg
			}
			activity.Points = append(activity.Points, p)
		}
		typeRows, err := s.q.GetObserverActivityHourlyPayloadTypes(ctx, sqlc.GetObserverActivityHourlyPayloadTypesParams{
			ObserverID: observerID,
			Column2:    sinceTS,
			TailStart:  tailStartTS,
			Until:      pgtype.Timestamptz{Time: until, Valid: true},
		})
		if err != nil {
			return nil, err
		}
		activity.PayloadTypes = make([]api.PayloadBreakdownItem, 0, len(typeRows))
		for _, v := range typeRows {
			payloadType := v.PayloadType
			activity.PayloadTypes = append(activity.PayloadTypes, api.PayloadBreakdownItem{
				PayloadType:     payloadType,
				PayloadTypeName: api.PayloadTypeName(payloadType),
				Count:           v.Count,
			})
		}
		return activity, nil
	}

	// Sub-hour buckets: the slots the in-memory counts cover come from them, the rest from raw rows in one pass.
	headUntil, tailFrom := until, until
	var counted obscount.ActivityWindow
	if interval == obscount.ActivitySlot {
		if counted, err = s.activityWindow(ctx, observerID, since, until); err != nil {
			return nil, err
		}
		if counted.Live() {
			headUntil, tailFrom = counted.From, counted.Until
		}
	}
	rows, err := s.q.GetObserverActivityRaw(ctx, sqlc.GetObserverActivityRawParams{
		Bin:        binWidth,
		ObserverID: observerID,
		Since:      sinceTS,
		HeadUntil:  pgtype.Timestamptz{Time: headUntil, Valid: true},
		TailFrom:   pgtype.Timestamptz{Time: tailFrom, Valid: true},
		Until:      pgtype.Timestamptz{Time: until, Valid: true},
	})
	if err != nil {
		return nil, err
	}
	buckets := map[time.Time]*activitySums{}
	types := map[int16]int64{}
	add := func(t time.Time, part activitySums) {
		b := buckets[t]
		if b == nil {
			b = &activitySums{}
			buckets[t] = b
		}
		b.merge(part)
	}
	for _, r := range rows {
		add(r.Bucket.Time, activitySums{observations: r.Observations, airtimeSum: r.AirtimeSum, airtimeN: r.AirtimeN,
			snrSum: r.SnrSum, snrMin: r.SnrMin, snrN: r.SnrN, rssiSum: r.RssiSum, rssiN: r.RssiN})
		payloadType := int16(-1)
		if r.PayloadType != nil {
			payloadType = *r.PayloadType
		}
		types[payloadType] += r.Observations
	}
	for t, b := range counted.Buckets {
		add(t, activitySums{observations: b.Observations, airtimeSum: b.AirtimeSum, airtimeN: b.AirtimeN,
			snrSum: b.SNRSum, snrMin: b.SNRMin, snrN: b.SNRN, rssiSum: b.RSSISum, rssiN: b.RSSIN})
		for payloadType, n := range b.Types {
			types[payloadType] += n
		}
	}
	activity.Points = make([]api.ObserverActivityPoint, 0, len(buckets))
	for _, t := range slices.SortedFunc(maps.Keys(buckets), time.Time.Compare) {
		b := buckets[t]
		activity.Points = append(activity.Points, b.point(t))
		activity.Summary.RecordedPackets += b.observations
	}
	activity.PayloadTypes = make([]api.PayloadBreakdownItem, 0, len(types))
	for payloadType, n := range types {
		activity.PayloadTypes = append(activity.PayloadTypes, api.PayloadBreakdownItem{
			PayloadType:     payloadType,
			PayloadTypeName: api.PayloadTypeName(payloadType),
			Count:           n,
		})
	}
	slices.SortFunc(activity.PayloadTypes, func(a, b api.PayloadBreakdownItem) int {
		return cmp.Or(cmp.Compare(b.Count, a.Count), cmp.Compare(a.PayloadType, b.PayloadType))
	})
	return activity, nil
}

// activityWindow is the part of [since, until) the in-memory counts cover, after any time retention may already
// have thinned: observations heard more than 30 minutes after the newest deleted packet are all still stored.
func (s *Store) activityWindow(ctx context.Context, observerID uuid.UUID, since, until time.Time) (obscount.ActivityWindow, error) {
	w := s.obsActivity.Window(observerID, since, until)
	if !w.Live() {
		return w, nil
	}
	deleted, err := s.q.GetRawDeletedBefore(ctx)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return obscount.ActivityWindow{}, err
	}
	if floor := deleted.Time.Add(30*time.Minute + time.Microsecond); deleted.Valid && w.From.Before(floor) {
		w = s.obsActivity.Window(observerID, floor, until)
	}
	return w, nil
}

// activitySums adds up a bucket's observations from raw rows and counted slots; its point is computed the same
// way from either.
type activitySums struct {
	observations, airtimeN, snrN, rssiN, rssiSum int64
	airtimeSum, snrSum                           float64
	snrMin                                       float32
}

func (b *activitySums) merge(p activitySums) {
	if p.snrN > 0 && (b.snrN == 0 || p.snrMin < b.snrMin) {
		b.snrMin = p.snrMin
	}
	b.observations += p.observations
	b.airtimeSum += p.airtimeSum
	b.airtimeN += p.airtimeN
	b.snrSum += p.snrSum
	b.snrN += p.snrN
	b.rssiSum += p.rssiSum
	b.rssiN += p.rssiN
}

func (b *activitySums) point(t time.Time) api.ObserverActivityPoint {
	p := api.ObserverActivityPoint{T: t.UnixMilli(), Observations: b.observations}
	if b.airtimeN > 0 {
		airtime := float32(b.airtimeSum)
		p.AirtimeMs = &airtime
	}
	if b.snrN > 0 {
		avg, min := float32(b.snrSum/float64(b.snrN)), b.snrMin
		if !math.IsNaN(float64(avg)) && !math.IsInf(float64(avg), 0) {
			p.SNRAvg = &avg
		}
		if !math.IsNaN(float64(min)) && !math.IsInf(float64(min), 0) {
			p.SNRMin = &min
		}
	}
	if b.rssiN > 0 {
		avg := float32(float64(b.rssiSum) / float64(b.rssiN))
		p.RSSIAvg = &avg
	}
	return p
}

func (s *Store) ListObserverAdverts(ctx context.Context, observerID uuid.UUID, cursor int64, limit int32) (api.Page[api.AdvertObservation], error) {
	// The statement filters on each observation's own payload type, so it serves only once every observation
	// carries one; until then the page is not ready.
	if s.payloadTypeGate && !s.payloadTypesReady(ctx) {
		return api.Page[api.AdvertObservation]{}, fmt.Errorf("observer adverts: %w", api.ErrPagesNotReady)
	}
	rows, err := s.q.ListObserverAdverts(ctx, sqlc.ListObserverAdvertsParams{
		ObserverID: observerID,
		CursorID:   cursor,
		RowLimit:   limit + 1, // fetch one extra to detect hasMore
	})
	if err != nil {
		slog.Error("api: ListObserverAdverts failed", "component", "db", "error", err)
		return api.Page[api.AdvertObservation]{}, err
	}
	return AdvertPage(rows, limit), nil
}

// AdvertPage is the adverts page for up to limit+1 rows in id order: the first limit rows, and the last one's id as
// the next cursor when there are more.
func AdvertPage(rows []sqlc.ListObserverAdvertsRow, limit int32) api.Page[api.AdvertObservation] {
	hasMore := len(rows) > int(limit)
	if hasMore {
		rows = rows[:limit]
	}
	items := make([]api.AdvertObservation, 0, len(rows))
	for _, v := range rows {
		rssi, snr := storedSignal(v.Rssi, v.Snr)
		items = append(items, api.AdvertObservation{
			PacketObservationSummary: api.PacketObservationSummary{
				ID:              v.ID,
				PacketHash:      v.PacketHashHex,
				PayloadType:     v.PayloadType,
				PayloadTypeName: api.PayloadTypeName(v.PayloadType),
				IATA:            v.Iata,
				HeardAt:         v.HeardAt.Time.UnixMilli(),
				RSSI:            rssi,
				SNR:             snr,
				HopCount:        &v.HopCount,
			},
			NodeName:      v.NodeName,
			NodePublicKey: &v.NodePublicKey,
		})
	}
	var nextCursor *int64
	if hasMore {
		last := items[len(items)-1].ID
		nextCursor = &last
	}
	return api.Page[api.AdvertObservation]{
		Items:      items,
		NextCursor: nextCursor,
		HasMore:    hasMore,
	}
}

func (s *Store) UpdateObserverStatus(ctx context.Context, p ingest.UpdateObserverStatusParams) (uuid.UUID, error) {
	// The status query uses NULL to keep values omitted by a partial report.
	params := sqlc.UpdateObserverStatusParams{
		PublicKey: p.PublicKey, Column2: p.DisplayName, Column3: p.ObserverType,
		SoftwareVersion: optional(p.SoftwareVersion), HardwareModel: optional(p.HardwareModel),
		FirmwareVersion: optional(p.FirmwareVersion), FirmwareBuild: optional(p.FirmwareBuild),
		BatteryLevel: p.BatteryLevel, UptimeSeconds: p.UptimeSeconds, StatusMetadata: p.StatusMetadata,
	}
	// Keep an absent radio unchanged. Replace reported settings together so
	// airtime cannot combine parts of two different presets.
	if p.RadioFreqMHz != 0 || p.RadioSF != 0 || p.RadioBWKHz != 0 || p.RadioCR != 0 {
		params.RadioFreqMhz, params.RadioSf = &p.RadioFreqMHz, &p.RadioSF
		params.RadioBwKhz, params.RadioCr = &p.RadioBWKHz, &p.RadioCR
	}
	return s.q.UpdateObserverStatus(ctx, params)
}

func (s *Store) GetObserverLastIATA(ctx context.Context, observerID uuid.UUID) (string, error) {
	return s.q.GetObserverLastIATA(ctx, observerID)
}

func (s *Store) GetObserverRadio(ctx context.Context, observerID uuid.UUID) (ingest.RadioSettings, error) {
	row, err := s.q.GetObserverRadio(ctx, observerID)
	if err != nil {
		return ingest.RadioSettings{}, err
	}
	var settings ingest.RadioSettings
	if row.RadioFreqMhz != nil {
		settings.FreqMHz = *row.RadioFreqMhz
	}
	if row.RadioSf != nil {
		settings.SF = *row.RadioSf
	}
	if row.RadioBwKhz != nil {
		settings.BWKHz = *row.RadioBwKhz
	}
	if row.RadioCr != nil {
		settings.CR = *row.RadioCr
	}
	return settings, nil
}

// brokerSignal maps a broker row's signal times; NULL is never.
func brokerSignal(name string, received, signal pgtype.Timestamptz) api.BrokerSignal {
	b := api.BrokerSignal{Name: name}
	if received.Valid {
		b.LastReceivedAt = received.Time
	}
	if signal.Valid {
		b.LastSignalAt = signal.Time
	}
	return b
}

// GetObserverBrokerSignal returns the signal times of the brokers GetObserver lists.
func (s *Store) GetObserverBrokerSignal(ctx context.Context, observerID uuid.UUID) ([]api.BrokerSignal, error) {
	rows, err := s.q.GetObserverBrokers(ctx, observerID)
	if err != nil {
		return nil, err
	}
	out := make([]api.BrokerSignal, 0, len(rows))
	for _, r := range rows {
		out = append(out, brokerSignal(r.BrokerName, r.LastRxAt, r.LastSignalAt))
	}
	return out, nil
}

// observerSignal reports whether the observer's signal is missing and which of its brokers strip it.
func (s *Store) observerSignal(ctx context.Context, publicKey []byte, now time.Time) (bool, []string, error) {
	rows, err := s.q.ObserverBrokerSignal(ctx, publicKey)
	if err != nil {
		return false, nil, err
	}
	brokers := make([]api.BrokerSignal, 0, len(rows))
	for _, r := range rows {
		brokers = append(brokers, brokerSignal(r.BrokerName, r.LastRxAt, r.LastSignalAt))
	}
	missing, stripping := api.SignalMissing(brokers, now)
	return missing, stripping, nil
}

func (s *Store) UpsertObserverBroker(ctx context.Context, observerID uuid.UUID, brokerName string, activity ingest.BrokerActivity) error {
	params := sqlc.UpsertObserverBrokerParams{
		ObserverID: observerID,
		BrokerName: brokerName,
		IsPacket:   activity >= ingest.BrokerPacket,
		IsReceived: activity >= ingest.BrokerReceived,
		HasSignal:  activity >= ingest.BrokerSignal,
	}
	return s.q.UpsertObserverBroker(ctx, params)
}

func (s *Store) UpsertObserverScope(ctx context.Context, observerID uuid.UUID, scopeID int32) error {
	return s.q.UpsertObserverScope(ctx, sqlc.UpsertObserverScopeParams{
		ObserverID: observerID,
		ScopeID:    scopeID,
	})
}

// UpdateObserverRegionScope records the observer's own OTA-reported region scope
// (the "self" field of a /neighbors report). Unrelated to UpsertObserverScope
// above, which links an observer to a named transport_scopes row matched by
// key fingerprint; this stores the raw OTA-configured scope string instead.
func (s *Store) UpdateObserverRegionScope(ctx context.Context, observerID uuid.UUID, regionScope string) error {
	return s.q.UpdateObserverRegionScope(ctx, sqlc.UpdateObserverRegionScopeParams{
		ID:          observerID,
		RegionScope: &regionScope,
	})
}

func (s *Store) GetObserverScopes(ctx context.Context, observerID uuid.UUID) ([]string, error) {
	return s.q.GetObserverScopes(ctx, observerID)
}

func (s *Store) IsObserverByPubkey(ctx context.Context, pubkey []byte) bool {
	_, err := s.q.GetObserverByPubkey(ctx, pubkey)
	return err == nil
}

// AdvertRoles reads both flags for a live node update in one database round trip.
func (s *Store) AdvertRoles(ctx context.Context, pubkey []byte) (isObserver, isPoller bool) {
	roles, err := s.q.GetAdvertRoles(ctx, pubkey)
	if err != nil {
		return false, false
	}
	return roles.IsObserver, roles.IsPoller
}

func (s *Store) DeleteOldTelemetry(ctx context.Context, cutoff time.Time) error {
	return s.q.DeleteOldTelemetry(ctx, pgtype.Timestamptz{Time: cutoff, Valid: true})
}

func (s *Store) DeleteOldObservers(ctx context.Context, cutoff time.Time) ([]uuid.UUID, error) {
	return s.q.DeleteOldObservers(ctx, pgtype.Timestamptz{Time: cutoff, Valid: true})
}

// ListObserverBrokerNames returns the brokers any observer was seen on in the last 30 days, by name.
func (s *Store) ListObserverBrokerNames(ctx context.Context) ([]string, error) {
	names, err := s.q.ListObserverBrokerNames(ctx)
	if err != nil {
		return nil, err
	}
	if names == nil {
		names = []string{}
	}
	return names, nil
}
