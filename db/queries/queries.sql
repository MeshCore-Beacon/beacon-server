-- Copyright 2026 Beacon Contributors
-- SPDX-License-Identifier: agpl

-- ============================================================
-- IATA CODES
-- ============================================================

-- name: UpsertIATA :exec
INSERT INTO iata_codes (iata)
VALUES ($1)
ON CONFLICT (iata) DO NOTHING;

-- name: AddIATAs :exec
INSERT INTO iata_codes (iata)
SELECT unnest(@iatas::bpchar[])
ON CONFLICT (iata) DO NOTHING;

-- name: GetIATA :one
SELECT * FROM iata_codes WHERE iata = $1;

-- name: ListIATAs :many
SELECT * FROM iata_codes ORDER BY iata;

-- name: ListHeardIATAs :many
SELECT DISTINCT last_iata::text AS iata FROM observers WHERE last_iata IS NOT NULL ORDER BY 1;

-- name: UpsertIATADetails :exec
INSERT INTO iata_codes (iata, display_name, approx_lat, approx_lng)
VALUES ($1, $2, $3, $4)
ON CONFLICT (iata) DO UPDATE SET
    display_name = EXCLUDED.display_name,
    approx_lat   = EXCLUDED.approx_lat,
    approx_lng   = EXCLUDED.approx_lng;

-- name: GetIATABorder :one
-- An imported MeshMapper boundary overrides the configured one. border is NULL
-- when neither exists; a missing row (unknown IATA) is sql.ErrNoRows, same
-- not-found distinction GetIATA already makes.
SELECT COALESCE(z.feature, i.border)::jsonb AS border
FROM iata_codes i
LEFT JOIN meshmapper_zone_boundaries z ON z.iata = i.iata
WHERE i.iata = $1;

-- name: UpsertIATABorder :exec
-- Written by the config-file-driven seeder (internal/config/seed.go), not a
-- runtime HTTP path. border is a full, pre-validated GeoJSON Feature with
-- bbox already computed -- see internal/config/border.go.
INSERT INTO iata_codes (iata, border)
VALUES ($1, $2)
ON CONFLICT (iata) DO UPDATE SET
    border = EXCLUDED.border;

-- ============================================================
-- TRANSPORT CODES
-- ============================================================

-- name: UpsertTransportScope :exec
INSERT INTO transport_scopes (name, display_name, transport_key, key_fingerprint)
VALUES ($1, $2, $3, $4)
ON CONFLICT (name) DO UPDATE SET
  display_name    = EXCLUDED.display_name,
  transport_key   = EXCLUDED.transport_key,
  key_fingerprint = EXCLUDED.key_fingerprint,
  imported_only   = FALSE;

-- name: GetTransportScopes :many
SELECT name, transport_key, key_fingerprint FROM transport_scopes WHERE NOT imported_only ORDER BY name;

-- name: GetTransportScopeByName :one
SELECT id FROM transport_scopes WHERE name = $1;

-- name: GetScopeNames :many
SELECT name FROM transport_scopes ORDER BY name;

-- name: GetScopeByName :one
-- Packets and IATAs cover every retained rollup hour; IATAs are those that heard the
-- scope's own packets. Observer and node counts are current memberships.
SELECT
    ts.name,
    COALESCE((SELECT SUM(s.packets) FROM analytics_hourly_scope_sets s WHERE s.scope_id = ts.id), 0)::bigint AS packet_count,
    (SELECT COUNT(*) FROM observer_scopes os WHERE os.scope_id = ts.id)::bigint AS observer_count,
    (SELECT COUNT(*) FROM nodes n WHERE n.default_scope_id = ts.id)::bigint AS node_count,
    cardinality(i.iatas)::bigint AS iata_count,
    i.iatas
FROM transport_scopes ts
CROSS JOIN LATERAL (
    SELECT COALESCE(array_agg(DISTINCT x.iata::text ORDER BY x.iata::text), '{}')::text[] AS iatas
    FROM analytics_hourly_scope_sets s CROSS JOIN LATERAL unnest(s.iatas) AS x(iata)
    WHERE s.scope_id = ts.id
) i
WHERE ts.name = $1;

-- ============================================================
-- OBSERVERS
-- ============================================================

-- name: UpsertObserver :one
-- Empty iata (status/neighbors) leaves last_iata alone; otherwise the newest iata_at wins.
INSERT INTO observers (public_key, observer_type, last_seen, last_iata, last_iata_at)
VALUES ($1, 'unknown', NOW(), NULLIF(sqlc.arg(iata)::text, ''),
        CASE WHEN sqlc.arg(iata)::text <> '' THEN sqlc.arg(iata_at)::timestamptz END)
ON CONFLICT (public_key) DO UPDATE SET
  last_seen         = NOW(),
  observation_count = observers.observation_count + 1,
  last_iata         = CASE WHEN EXCLUDED.last_iata IS NOT NULL
                            AND (observers.last_iata_at IS NULL OR EXCLUDED.last_iata_at > observers.last_iata_at)
                           THEN EXCLUDED.last_iata ELSE observers.last_iata END,
  last_iata_at      = GREATEST(observers.last_iata_at, EXCLUDED.last_iata_at)
RETURNING *;

-- name: UpdateObserverStatus :one
UPDATE observers SET
  display_name     = COALESCE(NULLIF($2, ''), display_name),
  observer_type    = COALESCE(NULLIF($3, ''), observer_type),
  software_version = COALESCE($4, software_version),
  hardware_model   = COALESCE($5, hardware_model),
  firmware_version = COALESCE($6, firmware_version),
  firmware_build   = COALESCE($7, firmware_build),
  radio_freq_mhz   = COALESCE($8, radio_freq_mhz),
  radio_sf         = COALESCE($9, radio_sf),
  radio_bw_khz     = COALESCE($10, radio_bw_khz),
  radio_cr         = COALESCE($11, radio_cr),
  battery_level    = COALESCE($12, battery_level),
  uptime_seconds   = COALESCE($13, uptime_seconds),
  status_metadata  = $14,
  last_status_at   = NOW(),
  last_seen        = NOW()
WHERE public_key = $1
RETURNING id;

-- name: TouchObservers :exec
-- Batched flush of coalesced presence bumps. GREATEST keeps a late flush
-- from regressing a newer write-through (e.g. a status update).
UPDATE observers o SET
  last_seen         = GREATEST(o.last_seen, v.seen),
  observation_count = COALESCE(o.observation_count, 0) + v.delta,
  last_iata         = CASE WHEN v.iata <> '' AND (o.last_iata_at IS NULL OR v.iata_at > o.last_iata_at)
                           THEN v.iata ELSE o.last_iata END,
  last_iata_at      = GREATEST(o.last_iata_at, v.iata_at)
FROM (
  SELECT unnest($1::uuid[]) AS id,
         unnest($2::timestamptz[]) AS seen,
         unnest($3::int[]) AS delta,
         unnest($4::text[]) AS iata,
         unnest($5::timestamptz[]) AS iata_at
) v
WHERE o.id = v.id;

-- name: UpsertObserverScope :exec
INSERT INTO observer_scopes (observer_id, scope_id, last_seen)
VALUES ($1, $2, NOW())
ON CONFLICT (observer_id, scope_id) DO UPDATE SET
  last_seen = NOW();

-- name: GetObserverScopes :many
SELECT ts.name FROM observer_scopes os
JOIN transport_scopes ts ON ts.id = os.scope_id
WHERE os.observer_id = $1
ORDER BY ts.name;

-- name: GetObserverByPubkey :one
SELECT * FROM observers WHERE public_key = $1;

-- name: GetObserverByID :one
SELECT * FROM observers WHERE id = $1;

-- name: GetObserverBrokers :many
-- A broker the observer has not been seen on for 30 days is no longer listed.
SELECT broker_name, last_seen, last_packet_at, last_rx_at, last_signal_at
FROM observer_brokers
WHERE observer_id = $1 AND last_seen > NOW() - INTERVAL '30 days'
ORDER BY last_seen DESC;

-- name: ObserverBrokerSignal :many
-- Per broker, when it last delivered a packet the observer received and one that carried signal.
SELECT ob.broker_name, ob.last_rx_at, ob.last_signal_at
FROM observers o
JOIN observer_brokers ob ON ob.observer_id = o.id
WHERE o.public_key = $1
ORDER BY ob.broker_name;

-- name: ListObserverBrokerNames :many
-- The brokers any observer was seen on in the last 30 days, for the observers filter.
SELECT DISTINCT broker_name FROM observer_brokers
WHERE last_seen > NOW() - INTERVAL '30 days'
ORDER BY broker_name;

-- name: ListObservers :many
-- Observers newest last_seen first; the cursor is the (last_seen, id) of the last row.
SELECT
  o.id,
  o.display_name,
  o.observer_type,
  o.last_status_at,
  o.radio_freq_mhz,
  o.radio_sf,
  o.radio_bw_khz,
  array_remove(array_agg(DISTINCT ts.name ORDER BY ts.name), NULL)::text[] AS scopes,
COALESCE(CASE
    WHEN GREATEST(COALESCE(o.last_status_at, o.last_seen), o.last_seen) > NOW() - INTERVAL '5 minutes' THEN 'online'
    ELSE 'offline'
END, 'offline')::text AS status,
COALESCE(o.last_iata, '')::text AS iata,
o.last_seen
FROM observers o
LEFT JOIN observer_brokers ob ON ob.observer_id = o.id
LEFT JOIN observer_scopes os ON os.observer_id = o.id
LEFT JOIN transport_scopes ts ON ts.id = os.scope_id
WHERE
  (COALESCE(cardinality($1::bpchar[]), 0) = 0 OR o.last_iata = ANY($1::bpchar[]))
  AND ($2 = '' OR o.observer_type = $2)
  AND ($3 = '' OR (ob.broker_name = $3 AND ob.last_seen > NOW() - INTERVAL '30 days'))
  AND ($4 = '' OR CASE
    WHEN GREATEST(COALESCE(o.last_status_at, o.last_seen), o.last_seen) > NOW() - INTERVAL '5 minutes' THEN 'online'
    ELSE 'offline'
  END = $4)
  AND ($5 = '' OR o.display_name ILIKE '%' || $5 || '%')
  AND (o.last_seen, o.id) < ($6::timestamptz, $9::uuid)
  AND ($8::text = '' OR EXISTS (
    SELECT 1 FROM observer_scopes os2
    JOIN transport_scopes ts2 ON ts2.id = os2.scope_id
    WHERE os2.observer_id = o.id AND ts2.name = $8::text
  ))
GROUP BY o.id
ORDER BY o.last_seen DESC, o.id DESC
LIMIT $7;

-- name: GetObserverLastIATA :one
SELECT COALESCE(last_iata, '')::text FROM observers WHERE id = $1;

-- name: GetObserverRadio :one
SELECT radio_freq_mhz, radio_bw_khz, radio_sf, radio_cr
FROM observers
WHERE id = $1;

-- name: InsertObserverTelemetry :exec
-- Inserts a telemetry snapshot for an observer. The reported_at timestamp should
-- be truncated to the configured resolution before calling to ensure deduplication.
INSERT INTO observer_telemetry (
    observer_id, reported_at, battery_voltage_mv, airtime_tx_secs,
    airtime_rx_secs, noise_floor_db, uptime_seconds, queue_length,
    debug_flags, receive_errors, status_site
) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, sqlc.narg(status_site))
ON CONFLICT (observer_id, reported_at) DO NOTHING;

-- name: GetObserverTelemetry :many
SELECT id, reported_at, battery_voltage_mv, airtime_tx_secs, airtime_rx_secs,
       noise_floor_db, uptime_seconds, queue_length, debug_flags, receive_errors
FROM observer_telemetry
WHERE observer_id = $1
  AND ($2::timestamptz IS NULL OR reported_at >= $2)
  AND ($3::timestamptz IS NULL OR reported_at <= $3)
  AND ($4::bigint = 0 OR id > $4::bigint)
ORDER BY reported_at ASC;

-- name: GetObserverTelemetrySince :many
-- The API's only telemetry shape (a start, no end): reported_at >= @since without the NULL branch.
SELECT id, reported_at, battery_voltage_mv, airtime_tx_secs, airtime_rx_secs,
       noise_floor_db, uptime_seconds, queue_length, debug_flags, receive_errors
FROM observer_telemetry
WHERE observer_id = @observer_id
  AND reported_at >= @since::timestamptz
  AND id > @after_id::bigint
ORDER BY reported_at ASC;

-- name: GetObserverActivityRaw :many
-- Sub-hour activity in one pass over idx_observations_observer: per bucket and payload type, the sums the store
-- turns into the buckets and the type mix. Two ranges: [since, head_until) and [tail_from, until); the store
-- fills the middle from its in-memory counts when it has them. Signal aggregates skip rows whose RSSI and SNR
-- are both zero or missing.
SELECT
  date_bin(@bin::interval, heard_at, TIMESTAMPTZ 'epoch')::timestamptz AS bucket,
  payload_type,
  COUNT(*)::bigint AS observations,
  COALESCE(SUM(airtime_ms::float8), 0)::float8 AS airtime_sum,
  COUNT(airtime_ms)::bigint AS airtime_n,
  COALESCE(SUM(snr::float8) FILTER (WHERE NOT (COALESCE(rssi, 0) = 0 AND COALESCE(snr, 0) = 0)), 0)::float8 AS snr_sum,
  COALESCE(MIN(snr)         FILTER (WHERE NOT (COALESCE(rssi, 0) = 0 AND COALESCE(snr, 0) = 0)), 0)::real AS snr_min,
  COUNT(snr)                FILTER (WHERE NOT (COALESCE(rssi, 0) = 0 AND COALESCE(snr, 0) = 0))::bigint AS snr_n,
  COALESCE(SUM(rssi)        FILTER (WHERE NOT (COALESCE(rssi, 0) = 0 AND COALESCE(snr, 0) = 0)), 0)::bigint AS rssi_sum,
  COUNT(rssi)               FILTER (WHERE NOT (COALESCE(rssi, 0) = 0 AND COALESCE(snr, 0) = 0))::bigint AS rssi_n
FROM packet_observations
WHERE observer_id = @observer_id
  AND ((heard_at >= @since::timestamptz AND heard_at < @head_until::timestamptz)
    OR (heard_at >= @tail_from::timestamptz AND heard_at < @until::timestamptz))
GROUP BY bucket, payload_type;

-- name: GetRawDeletedBefore :one
-- The newest packet time retention has deleted; observations heard after it plus 30 minutes are all still stored.
SELECT raw_deleted_before FROM analytics_raw_state LIMIT 1;

-- name: GetObserverActivityHourly :many
-- Hour-or-coarser buckets summed from the hourly rollup; same COALESCE-plus-count shape as the raw query.
-- Hours from @tail_start on aren't rolled yet and read raw rows.
WITH src AS (
  SELECT a.hour AS t, a.observations, a.airtime_ms, a.airtime_n, a.snr_sum, a.snr_n, a.snr_min, a.rssi_sum, a.rssi_n
  FROM analytics_hourly_observer_activity a
  WHERE a.observer_id = $1 AND a.hour >= $2::timestamptz AND a.hour < LEAST(@until::timestamptz, @tail_start::timestamptz)
  UNION ALL
  SELECT o.heard_at, 1::bigint, o.airtime_ms, (o.airtime_ms IS NOT NULL)::int::bigint,
         s.snr, (s.snr IS NOT NULL)::int::bigint, s.snr, s.rssi::bigint, (s.rssi IS NOT NULL)::int::bigint
  FROM packet_observations o CROSS JOIN
       LATERAL (SELECT CASE WHEN NOT (COALESCE(o.rssi, 0) = 0 AND COALESCE(o.snr, 0) = 0) THEN o.snr END AS snr,
                       CASE WHEN NOT (COALESCE(o.rssi, 0) = 0 AND COALESCE(o.snr, 0) = 0) THEN o.rssi END AS rssi) s
  WHERE o.observer_id = $1 AND o.heard_at >= GREATEST($2::timestamptz, @tail_start::timestamptz) AND o.heard_at < @until::timestamptz
)
SELECT
  date_bin($3::interval, t, TIMESTAMPTZ 'epoch')::timestamptz AS bucket,
  SUM(observations)::bigint AS observations,
  COALESCE(SUM(airtime_ms), 0)::real AS airtime_ms,
  SUM(airtime_n)::bigint AS airtime_n,
  COALESCE(SUM(snr_sum), 0)::real AS snr_sum,
  SUM(snr_n)::bigint AS snr_n,
  COALESCE(MIN(snr_min), 0)::real AS snr_min,
  COALESCE(SUM(rssi_sum), 0)::bigint AS rssi_sum,
  SUM(rssi_n)::bigint AS rssi_n
FROM src
GROUP BY 1
ORDER BY 1;

-- name: GetObserverActivityHourlyPayloadTypes :many
-- Same rollup/raw-tail split as GetObserverActivityHourly.
WITH src AS (
  SELECT a.payload_type, a.observations AS n
  FROM analytics_hourly_observer_activity a
  WHERE a.observer_id = $1 AND a.hour >= $2::timestamptz AND a.hour < LEAST(@until::timestamptz, @tail_start::timestamptz)
  UNION ALL
  SELECT COALESCE(o.payload_type, -1)::smallint, 1::bigint
  FROM packet_observations o
  WHERE o.observer_id = $1 AND o.heard_at >= GREATEST($2::timestamptz, @tail_start::timestamptz) AND o.heard_at < @until::timestamptz
)
SELECT payload_type, SUM(n)::bigint AS count
FROM src
GROUP BY payload_type
ORDER BY count DESC;

-- name: ListObserverAdverts :many
-- Advert observations (payload_type 4) heard by one observer, oldest id first, after @cursor_id
-- (0 starts at the beginning). Reads idx_observations_adverts; needs payload_type on every observation.
-- Keep missing-origin adverts; the generated key field expects a string, not NULL.
SELECT
  po.id,
  encode(po.packet_hash, 'hex') AS packet_hash_hex,
  p.payload_type,
  po.iata,
  po.heard_at,
  po.rssi,
  po.snr,
  po.hop_count,
  n.name AS node_name,
  COALESCE(encode(p.origin_pubkey, 'hex'), '')::text AS node_public_key
FROM packet_observations po
JOIN packets p ON p.packet_hash = po.packet_hash
LEFT JOIN nodes n ON n.public_key = p.origin_pubkey
WHERE po.observer_id = @observer_id
  AND po.payload_type = 4
  AND po.id > @cursor_id::bigint
ORDER BY po.id ASC
LIMIT @row_limit;

-- name: BackfillObservationPayloadTypes :one
-- Copies the packet's payload type onto the first @max_rows observations in [@from_id, @to_id),
-- in id order, that lack one. Rows that already carry a type are never touched. Returns how many
-- untyped rows it picked, how many it typed, and the last picked id (0 when it picked none).
WITH picked AS (
  SELECT id
  FROM packet_observations
  WHERE id >= @from_id::bigint AND id < @to_id::bigint
    AND payload_type IS NULL
  ORDER BY id
  LIMIT @max_rows::int
), typed AS (
  UPDATE packet_observations po
  SET payload_type = p.payload_type
  FROM packets p
  WHERE po.id = ANY(ARRAY(SELECT id FROM picked)) -- a pkey probe; a join to picked can seq-scan the table
    AND po.payload_type IS NULL
    AND p.packet_hash = po.packet_hash
  RETURNING po.id
)
SELECT
  (SELECT count(*) FROM picked)::bigint AS picked,
  (SELECT count(*) FROM typed)::bigint AS typed,
  COALESCE((SELECT max(id) FROM picked), 0)::bigint AS last_id;

-- name: HasUntypedObservations :one
-- Whether any observation up to @max_id lacks a payload type. A full scan, run at most once per
-- process by the payload-type backfill.
SELECT EXISTS (
  SELECT 1 FROM packet_observations
  WHERE payload_type IS NULL AND id <= @max_id::bigint
) AS untyped;

-- name: GetObservationIDRange :one
SELECT COALESCE(min(id), 0)::bigint AS min_id, COALESCE(max(id), 0)::bigint AS max_id
FROM packet_observations;

-- name: DeleteOldTelemetry :exec
-- Deletes telemetry rows older than the given cutoff. Called by the cleanup goroutine.
DELETE FROM observer_telemetry WHERE reported_at < $1;

-- name: DeleteOldObservers :many
-- Opt-in age-out: preserve retained history and manually recorded ownership.
-- Bound deletions per cleanup tick and skip observers being updated by ingest.
WITH expired AS (
    SELECT o.id
    FROM observers o
    WHERE o.last_seen < $1
      AND (o.last_status_at IS NULL OR o.last_status_at < $1)
      AND NOT EXISTS (SELECT 1 FROM packet_observations po WHERE po.observer_id = o.id)
      AND NOT EXISTS (SELECT 1 FROM observer_telemetry ot WHERE ot.observer_id = o.id)
      AND NOT EXISTS (SELECT 1 FROM observer_owners oo WHERE oo.observer_id = o.id)
    ORDER BY o.last_seen, o.id
    LIMIT 1000
    FOR UPDATE OF o SKIP LOCKED
)
DELETE FROM observers o USING expired e
WHERE o.id = e.id
RETURNING o.id;

-- ============================================================
-- OBSERVER BROKERS
-- ============================================================

-- name: UpsertObserverBroker :exec
-- last_rx_at is the newest packet the observer received through the broker, last_signal_at the newest of those
-- that carried RSSI or SNR.
INSERT INTO observer_brokers (observer_id, broker_name, last_seen, last_packet_at, last_rx_at, last_signal_at)
VALUES ($1, $2, NOW(), CASE WHEN @is_packet::boolean THEN NOW() END,
        CASE WHEN @is_received::boolean THEN NOW() END, CASE WHEN @has_signal::boolean THEN NOW() END)
ON CONFLICT (observer_id, broker_name) DO UPDATE SET
  last_seen = NOW(),
  last_packet_at = COALESCE(EXCLUDED.last_packet_at, observer_brokers.last_packet_at),
  -- GREATEST skips NULL and keeps a newer stored time when a delayed write lands late.
  last_rx_at = GREATEST(observer_brokers.last_rx_at, EXCLUDED.last_rx_at),
  last_signal_at = GREATEST(observer_brokers.last_signal_at, EXCLUDED.last_signal_at);

-- name: TouchObserverBrokers :exec
UPDATE observer_brokers ob SET
  last_seen      = GREATEST(ob.last_seen, v.seen),
  last_packet_at = GREATEST(ob.last_packet_at, v.packet),
  last_rx_at     = GREATEST(ob.last_rx_at, v.rx),
  last_signal_at = GREATEST(ob.last_signal_at, v.signal)
FROM (
  SELECT unnest($1::uuid[]) AS observer_id,
         unnest($2::text[]) AS broker_name,
         unnest($3::timestamptz[]) AS seen,
         unnest($4::timestamptz[]) AS packet,
         unnest($5::timestamptz[]) AS rx,
         unnest($6::timestamptz[]) AS signal
) v
WHERE ob.observer_id = v.observer_id AND ob.broker_name = v.broker_name;

-- ============================================================
-- PACKETS
-- ============================================================

-- name: UpsertPacket :one
-- A new TRACE packet adds itself to its tag summary in the same statement, so the summary
-- can't miss a stored packet. 'TRACE' > 'PING'; keep the payload with the most reached hops.
WITH up AS (
INSERT INTO packets (
  packet_hash,
  payload_type,
  payload_version,
  route_type,
  transport_codes_present,
  region_code,
  sub_region_code,
  origin_pubkey,
  raw_payload,
  raw_header,
  parsed_payload,
  channel_hash,
  scope_id,
  trace_tag,
  first_heard_at,
  last_heard_at,
  brokers
) VALUES (
  $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, NOW(), NOW(),
  CASE WHEN sqlc.arg(broker)::text = '' THEN '{}'::text[] ELSE ARRAY[sqlc.arg(broker)::text] END
)
ON CONFLICT (packet_hash) DO UPDATE SET
  last_heard_at = NOW(),
  -- The set only grows. Ingest accepts a bounded number of broker names, which bounds it.
  brokers = CASE WHEN sqlc.arg(broker)::text = '' OR sqlc.arg(broker)::text = ANY(packets.brokers)
                 THEN packets.brokers ELSE array_append(packets.brokers, sqlc.arg(broker)::text) END
RETURNING packet_hash, payload_type, payload_version, route_type, transport_codes_present, region_code, sub_region_code, origin_pubkey, raw_payload, raw_header, parsed_payload, decrypted, channel_hash, first_heard_at, last_heard_at, trace_tag, scope_id, (xmax = 0)
AS inserted
), trace AS (
  INSERT INTO trace_tags (trace_tag, first_heard_at, last_heard_at, packet_count, trace_type, scope_id, best_payload)
  SELECT u.trace_tag, u.first_heard_at, u.last_heard_at, 1, u.parsed_payload->>'type', u.scope_id, u.parsed_payload
  FROM up u
  WHERE u.inserted AND u.trace_tag IS NOT NULL
  ON CONFLICT (trace_tag) DO UPDATE SET
    packet_count   = trace_tags.packet_count + 1,
    trace_type     = GREATEST(trace_tags.trace_type, EXCLUDED.trace_type),
    scope_id       = COALESCE(trace_tags.scope_id, EXCLUDED.scope_id),
    best_payload   = CASE WHEN EXCLUDED.best_path_len > trace_tags.best_path_len
                          THEN EXCLUDED.best_payload ELSE trace_tags.best_payload END,
    best_path_len  = GREATEST(trace_tags.best_path_len, EXCLUDED.best_path_len)
)
SELECT packet_hash, payload_type, payload_version, route_type, transport_codes_present, region_code, sub_region_code, origin_pubkey, raw_payload, raw_header, parsed_payload, decrypted, channel_hash, first_heard_at, last_heard_at, inserted
FROM up;

-- name: SetPacketDecrypted :exec
UPDATE packets SET decrypted = true WHERE packet_hash = $1;

-- name: TouchPackets :exec
-- brokers holds, per packet, the comma-joined names of brokers that delivered it since the last flush, '' for
-- none. They are merged into the stored set, never written over it, so two flushes cannot lose each other's names.
UPDATE packets p SET
  last_heard_at = GREATEST(p.last_heard_at, v.heard),
  brokers = CASE WHEN v.brokers = '' OR string_to_array(v.brokers, ',') <@ p.brokers THEN p.brokers
                 ELSE (SELECT array_agg(DISTINCT b ORDER BY b) FROM unnest(p.brokers || string_to_array(v.brokers, ',')) b) END
FROM (
  SELECT unnest($1::bytea[]) AS packet_hash,
         unnest($2::timestamptz[]) AS heard,
         unnest($3::text[]) AS brokers
) v
WHERE p.packet_hash = v.packet_hash;

-- name: GetPacketByHash :one
SELECT p.*, ts.name AS scope_name,
    cm.sender_name AS cm_sender_name,
    cm.content AS cm_content,
    cm.sent_at AS cm_sent_at
FROM packets p
LEFT JOIN transport_scopes ts ON ts.id = p.scope_id
LEFT JOIN channel_messages cm ON cm.packet_hash = p.packet_hash
WHERE p.packet_hash = $1;

-- name: GetPacketsByTraceTag :many
-- Return distinct observation IATAs in first-heard order for path resolution,
-- without fetching full observations separately for every trace packet.
SELECT encode(p.packet_hash, 'hex') AS packet_hash_hex,
    p.route_type,
    p.first_heard_at,
    p.last_heard_at,
    p.parsed_payload,
    p.scope_id,
    ts.name AS scope_name,
    ARRAY(
        SELECT po.iata
        FROM packet_observations po
        WHERE po.packet_hash = p.packet_hash
        GROUP BY po.iata
        ORDER BY MIN(po.heard_at), po.iata
    )::bpchar[] AS iatas
FROM packets p
LEFT JOIN transport_scopes ts ON ts.id = p.scope_id
WHERE p.trace_tag = decode($1, 'hex')
ORDER BY p.first_heard_at ASC;

-- name: ListPacketsPage :many
-- Unfiltered packet page: newest (last_heard_at, packet_hash) first.
WITH page AS MATERIALIZED (
  SELECT p.packet_hash, p.last_heard_at AS k FROM packets p
  WHERE (p.last_heard_at, p.packet_hash) < (@cursor_ts::timestamptz, @cursor_hash::bytea)
  ORDER BY p.last_heard_at DESC, p.packet_hash DESC
  LIMIT @page_limit
)
SELECT
  p.packet_hash,
  p.payload_type,
  COALESCE(CASE
    WHEN p.payload_type = 4 AND jsonb_typeof(p.parsed_payload #> '{appData,name}') = 'string'
      THEN p.parsed_payload #>> '{appData,name}'
    WHEN p.payload_type = 3 AND p.parsed_payload ->> 'type' = 'ACK'
      AND jsonb_typeof(p.parsed_payload -> 'checksum') = 'string'
      AND p.parsed_payload ->> 'checksum' ~ '^[0-9a-fA-F]{8}$'
      THEN 'ACK ' || lower(p.parsed_payload ->> 'checksum')
    WHEN p.payload_type = 9 AND p.parsed_payload ->> 'type' IN ('TRACE', 'PING')
      AND jsonb_typeof(p.parsed_payload -> 'traceTag') = 'string'
      AND p.parsed_payload ->> 'traceTag' ~ '^[0-9a-fA-F]{8}$'
      THEN (p.parsed_payload ->> 'type') || ' ' || lower(p.parsed_payload ->> 'traceTag')
    END, '')::text AS summary,
  p.route_type,
  p.first_heard_at,
  p.last_heard_at,
  p.scope_id,
  ts.name AS scope_name,
  p.observation_count AS observation_count,
  -- sqlc loses LATERAL nullability; these scalar defaults are ignored when observer_id is NULL.
  po.observer_id AS latest_observer_id,
  o.display_name AS latest_observer_name,
  COALESCE(po.iata, ''::bpchar) AS latest_observer_iata,
  COALESCE(po.path_length_byte, 0::smallint) AS latest_observer_path_length_byte,
  COALESCE(po.hash_size, 0::smallint) AS latest_observer_hash_size,
  COALESCE(po.hop_count, 0::smallint) AS latest_observer_hop_count,
  po.path_bytes AS latest_observer_path_bytes,
  p.raw_payload,
  p.origin_pubkey
FROM page pg
JOIN packets p ON p.packet_hash = pg.packet_hash
LEFT JOIN LATERAL (
  SELECT observer_id, iata, path_length_byte, hash_size, hop_count, path_bytes
  FROM packet_observations
  WHERE packet_hash = p.packet_hash
  ORDER BY heard_at DESC, id DESC
  LIMIT 1
) po ON true
LEFT JOIN observers o ON o.id = po.observer_id
LEFT JOIN transport_scopes ts ON ts.id = p.scope_id
ORDER BY pg.k DESC, pg.packet_hash DESC;

-- name: ListPacketsByTypes :many
-- One range per (payload type, route type) pair; DISTINCT keeps a repeated type from returning rows twice.
WITH page AS MATERIALIZED (
  SELECT x.packet_hash, x.last_heard_at AS k
  FROM (SELECT DISTINCT unnest(@payload_types::smallint[])) pt(t)
  CROSS JOIN (SELECT DISTINCT unnest(@route_types::smallint[])) rt(t)
  CROSS JOIN LATERAL (
    SELECT p.packet_hash, p.last_heard_at FROM packets p
    WHERE p.payload_type = pt.t AND p.route_type = rt.t
      AND (p.last_heard_at, p.packet_hash) < (@cursor_ts::timestamptz, @cursor_hash::bytea)
    ORDER BY p.last_heard_at DESC, p.packet_hash DESC
    LIMIT @page_limit
  ) x
  ORDER BY x.last_heard_at DESC, x.packet_hash DESC
  LIMIT @page_limit
)
SELECT
  p.packet_hash,
  p.payload_type,
  COALESCE(CASE
    WHEN p.payload_type = 4 AND jsonb_typeof(p.parsed_payload #> '{appData,name}') = 'string'
      THEN p.parsed_payload #>> '{appData,name}'
    WHEN p.payload_type = 3 AND p.parsed_payload ->> 'type' = 'ACK'
      AND jsonb_typeof(p.parsed_payload -> 'checksum') = 'string'
      AND p.parsed_payload ->> 'checksum' ~ '^[0-9a-fA-F]{8}$'
      THEN 'ACK ' || lower(p.parsed_payload ->> 'checksum')
    WHEN p.payload_type = 9 AND p.parsed_payload ->> 'type' IN ('TRACE', 'PING')
      AND jsonb_typeof(p.parsed_payload -> 'traceTag') = 'string'
      AND p.parsed_payload ->> 'traceTag' ~ '^[0-9a-fA-F]{8}$'
      THEN (p.parsed_payload ->> 'type') || ' ' || lower(p.parsed_payload ->> 'traceTag')
    END, '')::text AS summary,
  p.route_type,
  p.first_heard_at,
  p.last_heard_at,
  p.scope_id,
  ts.name AS scope_name,
  p.observation_count AS observation_count,
  -- sqlc loses LATERAL nullability; these scalar defaults are ignored when observer_id is NULL.
  po.observer_id AS latest_observer_id,
  o.display_name AS latest_observer_name,
  COALESCE(po.iata, ''::bpchar) AS latest_observer_iata,
  COALESCE(po.path_length_byte, 0::smallint) AS latest_observer_path_length_byte,
  COALESCE(po.hash_size, 0::smallint) AS latest_observer_hash_size,
  COALESCE(po.hop_count, 0::smallint) AS latest_observer_hop_count,
  po.path_bytes AS latest_observer_path_bytes,
  p.raw_payload,
  p.origin_pubkey
FROM page pg
JOIN packets p ON p.packet_hash = pg.packet_hash
LEFT JOIN LATERAL (
  SELECT observer_id, iata, path_length_byte, hash_size, hop_count, path_bytes
  FROM packet_observations
  WHERE packet_hash = p.packet_hash
  ORDER BY heard_at DESC, id DESC
  LIMIT 1
) po ON true
LEFT JOIN observers o ON o.id = po.observer_id
LEFT JOIN transport_scopes ts ON ts.id = p.scope_id
ORDER BY pg.k DESC, pg.packet_hash DESC;

-- name: ListPacketsByScopes :many
-- One range per named scope; a zero-hit scope costs a single index probe.
WITH page AS MATERIALIZED (
  SELECT x.packet_hash, x.last_heard_at AS k
  FROM transport_scopes s
  CROSS JOIN LATERAL (
    SELECT p.packet_hash, p.last_heard_at FROM packets p
    WHERE p.scope_id = s.id
      AND (p.last_heard_at, p.packet_hash) < (@cursor_ts::timestamptz, @cursor_hash::bytea)
    ORDER BY p.last_heard_at DESC, p.packet_hash DESC
    LIMIT @page_limit
  ) x
  WHERE s.name = ANY(@scope_names::text[])
  ORDER BY x.last_heard_at DESC, x.packet_hash DESC
  LIMIT @page_limit
)
SELECT
  p.packet_hash,
  p.payload_type,
  COALESCE(CASE
    WHEN p.payload_type = 4 AND jsonb_typeof(p.parsed_payload #> '{appData,name}') = 'string'
      THEN p.parsed_payload #>> '{appData,name}'
    WHEN p.payload_type = 3 AND p.parsed_payload ->> 'type' = 'ACK'
      AND jsonb_typeof(p.parsed_payload -> 'checksum') = 'string'
      AND p.parsed_payload ->> 'checksum' ~ '^[0-9a-fA-F]{8}$'
      THEN 'ACK ' || lower(p.parsed_payload ->> 'checksum')
    WHEN p.payload_type = 9 AND p.parsed_payload ->> 'type' IN ('TRACE', 'PING')
      AND jsonb_typeof(p.parsed_payload -> 'traceTag') = 'string'
      AND p.parsed_payload ->> 'traceTag' ~ '^[0-9a-fA-F]{8}$'
      THEN (p.parsed_payload ->> 'type') || ' ' || lower(p.parsed_payload ->> 'traceTag')
    END, '')::text AS summary,
  p.route_type,
  p.first_heard_at,
  p.last_heard_at,
  p.scope_id,
  ts.name AS scope_name,
  p.observation_count AS observation_count,
  -- sqlc loses LATERAL nullability; these scalar defaults are ignored when observer_id is NULL.
  po.observer_id AS latest_observer_id,
  o.display_name AS latest_observer_name,
  COALESCE(po.iata, ''::bpchar) AS latest_observer_iata,
  COALESCE(po.path_length_byte, 0::smallint) AS latest_observer_path_length_byte,
  COALESCE(po.hash_size, 0::smallint) AS latest_observer_hash_size,
  COALESCE(po.hop_count, 0::smallint) AS latest_observer_hop_count,
  po.path_bytes AS latest_observer_path_bytes,
  p.raw_payload,
  p.origin_pubkey
FROM page pg
JOIN packets p ON p.packet_hash = pg.packet_hash
LEFT JOIN LATERAL (
  SELECT observer_id, iata, path_length_byte, hash_size, hop_count, path_bytes
  FROM packet_observations
  WHERE packet_hash = p.packet_hash
  ORDER BY heard_at DESC, id DESC
  LIMIT 1
) po ON true
LEFT JOIN observers o ON o.id = po.observer_id
LEFT JOIN transport_scopes ts ON ts.id = p.scope_id
ORDER BY pg.k DESC, pg.packet_hash DESC;

-- name: ListPacketsByScopesTypes :many
-- ListPacketsByScopes with the type tests inside each scope range (index-only through the included columns).
WITH page AS MATERIALIZED (
  SELECT x.packet_hash, x.last_heard_at AS k
  FROM transport_scopes s
  CROSS JOIN LATERAL (
    SELECT p.packet_hash, p.last_heard_at FROM packets p
    WHERE p.scope_id = s.id
      AND (p.last_heard_at, p.packet_hash) < (@cursor_ts::timestamptz, @cursor_hash::bytea)
      AND p.payload_type = ANY(@payload_types::smallint[]) AND p.route_type = ANY(@route_types::smallint[])
    ORDER BY p.last_heard_at DESC, p.packet_hash DESC
    LIMIT @page_limit
  ) x
  WHERE s.name = ANY(@scope_names::text[])
  ORDER BY x.last_heard_at DESC, x.packet_hash DESC
  LIMIT @page_limit
)
SELECT
  p.packet_hash,
  p.payload_type,
  COALESCE(CASE
    WHEN p.payload_type = 4 AND jsonb_typeof(p.parsed_payload #> '{appData,name}') = 'string'
      THEN p.parsed_payload #>> '{appData,name}'
    WHEN p.payload_type = 3 AND p.parsed_payload ->> 'type' = 'ACK'
      AND jsonb_typeof(p.parsed_payload -> 'checksum') = 'string'
      AND p.parsed_payload ->> 'checksum' ~ '^[0-9a-fA-F]{8}$'
      THEN 'ACK ' || lower(p.parsed_payload ->> 'checksum')
    WHEN p.payload_type = 9 AND p.parsed_payload ->> 'type' IN ('TRACE', 'PING')
      AND jsonb_typeof(p.parsed_payload -> 'traceTag') = 'string'
      AND p.parsed_payload ->> 'traceTag' ~ '^[0-9a-fA-F]{8}$'
      THEN (p.parsed_payload ->> 'type') || ' ' || lower(p.parsed_payload ->> 'traceTag')
    END, '')::text AS summary,
  p.route_type,
  p.first_heard_at,
  p.last_heard_at,
  p.scope_id,
  ts.name AS scope_name,
  p.observation_count AS observation_count,
  -- sqlc loses LATERAL nullability; these scalar defaults are ignored when observer_id is NULL.
  po.observer_id AS latest_observer_id,
  o.display_name AS latest_observer_name,
  COALESCE(po.iata, ''::bpchar) AS latest_observer_iata,
  COALESCE(po.path_length_byte, 0::smallint) AS latest_observer_path_length_byte,
  COALESCE(po.hash_size, 0::smallint) AS latest_observer_hash_size,
  COALESCE(po.hop_count, 0::smallint) AS latest_observer_hop_count,
  po.path_bytes AS latest_observer_path_bytes,
  p.raw_payload,
  p.origin_pubkey
FROM page pg
JOIN packets p ON p.packet_hash = pg.packet_hash
LEFT JOIN LATERAL (
  SELECT observer_id, iata, path_length_byte, hash_size, hop_count, path_bytes
  FROM packet_observations
  WHERE packet_hash = p.packet_hash
  ORDER BY heard_at DESC, id DESC
  LIMIT 1
) po ON true
LEFT JOIN observers o ON o.id = po.observer_id
LEFT JOIN transport_scopes ts ON ts.id = p.scope_id
ORDER BY pg.k DESC, pg.packet_hash DESC;

-- name: ListPacketsWindow :many
-- first_heard_at window. Branch 1 walks last_heard_at down to since; branch 2 adds the rows a concurrent
-- upsert left with last_heard_at below first_heard_at, which that bound cannot see.
WITH page AS MATERIALIZED (
  SELECT u.packet_hash, u.k FROM (
    (SELECT p.packet_hash, p.last_heard_at AS k FROM packets p
     WHERE p.last_heard_at >= @since_ts::timestamptz
       AND (p.last_heard_at, p.packet_hash) < (@cursor_ts::timestamptz, @cursor_hash::bytea)
       AND (p.first_heard_at >= @since_ts AND p.first_heard_at <= @until_ts::timestamptz) IS TRUE
       AND p.payload_type = ANY(@payload_types::smallint[]) AND p.route_type = ANY(@route_types::smallint[])
     ORDER BY p.last_heard_at DESC, p.packet_hash DESC
     LIMIT @page_limit)
    UNION ALL
    (SELECT p.packet_hash, p.last_heard_at AS k FROM packets p
     WHERE (p.first_heard_at > p.last_heard_at) IS TRUE
       AND (p.first_heard_at >= @since_ts AND p.first_heard_at <= @until_ts
            AND p.last_heard_at < @since_ts
            AND (p.last_heard_at, p.packet_hash) < (@cursor_ts, @cursor_hash)
            AND p.payload_type = ANY(@payload_types) AND p.route_type = ANY(@route_types)) IS TRUE)
  ) u
  ORDER BY u.k DESC, u.packet_hash DESC
  LIMIT @page_limit
)
SELECT
  p.packet_hash,
  p.payload_type,
  COALESCE(CASE
    WHEN p.payload_type = 4 AND jsonb_typeof(p.parsed_payload #> '{appData,name}') = 'string'
      THEN p.parsed_payload #>> '{appData,name}'
    WHEN p.payload_type = 3 AND p.parsed_payload ->> 'type' = 'ACK'
      AND jsonb_typeof(p.parsed_payload -> 'checksum') = 'string'
      AND p.parsed_payload ->> 'checksum' ~ '^[0-9a-fA-F]{8}$'
      THEN 'ACK ' || lower(p.parsed_payload ->> 'checksum')
    WHEN p.payload_type = 9 AND p.parsed_payload ->> 'type' IN ('TRACE', 'PING')
      AND jsonb_typeof(p.parsed_payload -> 'traceTag') = 'string'
      AND p.parsed_payload ->> 'traceTag' ~ '^[0-9a-fA-F]{8}$'
      THEN (p.parsed_payload ->> 'type') || ' ' || lower(p.parsed_payload ->> 'traceTag')
    END, '')::text AS summary,
  p.route_type,
  p.first_heard_at,
  p.last_heard_at,
  p.scope_id,
  ts.name AS scope_name,
  p.observation_count AS observation_count,
  -- sqlc loses LATERAL nullability; these scalar defaults are ignored when observer_id is NULL.
  po.observer_id AS latest_observer_id,
  o.display_name AS latest_observer_name,
  COALESCE(po.iata, ''::bpchar) AS latest_observer_iata,
  COALESCE(po.path_length_byte, 0::smallint) AS latest_observer_path_length_byte,
  COALESCE(po.hash_size, 0::smallint) AS latest_observer_hash_size,
  COALESCE(po.hop_count, 0::smallint) AS latest_observer_hop_count,
  po.path_bytes AS latest_observer_path_bytes,
  p.raw_payload,
  p.origin_pubkey
FROM page pg
JOIN packets p ON p.packet_hash = pg.packet_hash
LEFT JOIN LATERAL (
  SELECT observer_id, iata, path_length_byte, hash_size, hop_count, path_bytes
  FROM packet_observations
  WHERE packet_hash = p.packet_hash
  ORDER BY heard_at DESC, id DESC
  LIMIT 1
) po ON true
LEFT JOIN observers o ON o.id = po.observer_id
LEFT JOIN transport_scopes ts ON ts.id = p.scope_id
ORDER BY pg.k DESC, pg.packet_hash DESC;

-- name: ListPacketsWindowScoped :many
-- ListPacketsWindow with branch 1 run once per named scope and branch 2 limited to those scopes.
WITH page AS MATERIALIZED (
  SELECT u.packet_hash, u.k FROM (
    (SELECT x.packet_hash, x.last_heard_at AS k
     FROM transport_scopes s
     CROSS JOIN LATERAL (
       SELECT p.packet_hash, p.last_heard_at FROM packets p
       WHERE p.scope_id = s.id
         AND p.last_heard_at >= @since_ts::timestamptz
         AND (p.last_heard_at, p.packet_hash) < (@cursor_ts::timestamptz, @cursor_hash::bytea)
         AND (p.first_heard_at >= @since_ts AND p.first_heard_at <= @until_ts::timestamptz) IS TRUE
         AND p.payload_type = ANY(@payload_types::smallint[]) AND p.route_type = ANY(@route_types::smallint[])
       ORDER BY p.last_heard_at DESC, p.packet_hash DESC
       LIMIT @page_limit) x
     WHERE s.name = ANY(@scope_names::text[]))
    UNION ALL
    (SELECT p.packet_hash, p.last_heard_at AS k FROM packets p
     WHERE (p.first_heard_at > p.last_heard_at) IS TRUE
       AND (p.first_heard_at >= @since_ts AND p.first_heard_at <= @until_ts
            AND p.last_heard_at < @since_ts
            AND (p.last_heard_at, p.packet_hash) < (@cursor_ts, @cursor_hash)
            AND p.payload_type = ANY(@payload_types) AND p.route_type = ANY(@route_types)
            AND p.scope_id = ANY(ARRAY(SELECT id FROM transport_scopes WHERE name = ANY(@scope_names)))) IS TRUE)
  ) u
  ORDER BY u.k DESC, u.packet_hash DESC
  LIMIT @page_limit
)
SELECT
  p.packet_hash,
  p.payload_type,
  COALESCE(CASE
    WHEN p.payload_type = 4 AND jsonb_typeof(p.parsed_payload #> '{appData,name}') = 'string'
      THEN p.parsed_payload #>> '{appData,name}'
    WHEN p.payload_type = 3 AND p.parsed_payload ->> 'type' = 'ACK'
      AND jsonb_typeof(p.parsed_payload -> 'checksum') = 'string'
      AND p.parsed_payload ->> 'checksum' ~ '^[0-9a-fA-F]{8}$'
      THEN 'ACK ' || lower(p.parsed_payload ->> 'checksum')
    WHEN p.payload_type = 9 AND p.parsed_payload ->> 'type' IN ('TRACE', 'PING')
      AND jsonb_typeof(p.parsed_payload -> 'traceTag') = 'string'
      AND p.parsed_payload ->> 'traceTag' ~ '^[0-9a-fA-F]{8}$'
      THEN (p.parsed_payload ->> 'type') || ' ' || lower(p.parsed_payload ->> 'traceTag')
    END, '')::text AS summary,
  p.route_type,
  p.first_heard_at,
  p.last_heard_at,
  p.scope_id,
  ts.name AS scope_name,
  p.observation_count AS observation_count,
  -- sqlc loses LATERAL nullability; these scalar defaults are ignored when observer_id is NULL.
  po.observer_id AS latest_observer_id,
  o.display_name AS latest_observer_name,
  COALESCE(po.iata, ''::bpchar) AS latest_observer_iata,
  COALESCE(po.path_length_byte, 0::smallint) AS latest_observer_path_length_byte,
  COALESCE(po.hash_size, 0::smallint) AS latest_observer_hash_size,
  COALESCE(po.hop_count, 0::smallint) AS latest_observer_hop_count,
  po.path_bytes AS latest_observer_path_bytes,
  p.raw_payload,
  p.origin_pubkey
FROM page pg
JOIN packets p ON p.packet_hash = pg.packet_hash
LEFT JOIN LATERAL (
  SELECT observer_id, iata, path_length_byte, hash_size, hop_count, path_bytes
  FROM packet_observations
  WHERE packet_hash = p.packet_hash
  ORDER BY heard_at DESC, id DESC
  LIMIT 1
) po ON true
LEFT JOIN observers o ON o.id = po.observer_id
LEFT JOIN transport_scopes ts ON ts.id = p.scope_id
ORDER BY pg.k DESC, pg.packet_hash DESC;

-- name: ListPacketsByIATAs :many
-- The original region page statement, before the site read model: no page runs it (planpolicy.VerificationOnly);
-- tests compare region pages with it. IATA-filtered packet list, driven from idx_observations_iata_heard.
-- Walking packets newest-first and probing for the site probes ~589k packets
-- to fill a page for a quiet site; walking the site's own observation log is
-- proportional to the page size instead. Results are ordered by when the
-- requested sites heard the packet (site-local recency) and the cursor
-- follows that ordering. scan_depth caps how deep each site's observation
-- log is walked. A packet repeats once per observer that heard it, so a
-- page can collapse to fewer distinct packets than were asked for without
-- the site being exhausted. scan_saturated reports whether any site hit
-- that cap and scan_floor the oldest heard_at they all cover, so a short
-- page can keep paging instead of reading as the end of the data.
WITH scanned AS (
  SELECT req.iata AS req_iata, hits.packet_hash, hits.heard_at
  FROM unnest(@iatas::bpchar[]) AS req(iata)
  CROSS JOIN LATERAL (
    SELECT po3.packet_hash, po3.heard_at
    FROM packet_observations po3
    JOIN packets p2 ON p2.packet_hash = po3.packet_hash
    WHERE po3.iata = req.iata
      AND po3.heard_at < COALESCE(@cursor_ts::timestamptz, 'infinity'::timestamptz)
      AND (COALESCE(cardinality(@payload_types::smallint[]), 0) = 0 OR p2.payload_type = ANY(@payload_types::smallint[]))
      AND (COALESCE(cardinality(@route_types::smallint[]), 0) = 0 OR p2.route_type = ANY(@route_types::smallint[]))
      AND (@since_ts::timestamptz IS NULL OR p2.first_heard_at >= @since_ts)
      AND (@until_ts::timestamptz IS NULL OR p2.first_heard_at <= @until_ts)
      AND (COALESCE(cardinality(@scope_names::text[]), 0) = 0 OR EXISTS (
        SELECT 1 FROM transport_scopes ts2
        WHERE ts2.id = p2.scope_id AND ts2.name = ANY(@scope_names::text[])))
    ORDER BY po3.heard_at DESC
    LIMIT @scan_depth
  ) hits
),
-- A site that filled scan_depth still has unread history below its floor.
-- The newest such floor is the point above which every site is covered.
saturation AS (
  SELECT
    COUNT(*) > 0 AS scan_saturated,
    MAX(floor_ts)::timestamptz AS scan_floor
  FROM (
    SELECT MIN(heard_at) AS floor_ts
    FROM scanned
    GROUP BY req_iata
    HAVING COUNT(*) >= @scan_depth
  ) filled
),
page AS (
  SELECT scanned.packet_hash, MAX(scanned.heard_at)::timestamptz AS site_heard_at
  FROM scanned
  GROUP BY scanned.packet_hash
  HAVING (@cursor_ts::timestamptz IS NULL OR NOT EXISTS (
    SELECT 1 FROM packet_observations px
    WHERE px.packet_hash = scanned.packet_hash
      AND px.iata = ANY(@iatas::bpchar[])
      AND px.heard_at >= @cursor_ts))
  ORDER BY site_heard_at DESC
  LIMIT @page_limit
)
SELECT
  p.packet_hash,
  p.payload_type,
  COALESCE(CASE
    WHEN p.payload_type = 4 AND jsonb_typeof(p.parsed_payload #> '{appData,name}') = 'string'
      THEN p.parsed_payload #>> '{appData,name}'
    WHEN p.payload_type = 3 AND p.parsed_payload ->> 'type' = 'ACK'
      AND jsonb_typeof(p.parsed_payload -> 'checksum') = 'string'
      AND p.parsed_payload ->> 'checksum' ~ '^[0-9a-fA-F]{8}$'
      THEN 'ACK ' || lower(p.parsed_payload ->> 'checksum')
    WHEN p.payload_type = 9 AND p.parsed_payload ->> 'type' IN ('TRACE', 'PING')
      AND jsonb_typeof(p.parsed_payload -> 'traceTag') = 'string'
      AND p.parsed_payload ->> 'traceTag' ~ '^[0-9a-fA-F]{8}$'
      THEN (p.parsed_payload ->> 'type') || ' ' || lower(p.parsed_payload ->> 'traceTag')
    END, '')::text AS summary,
  p.route_type,
  p.first_heard_at,
  p.last_heard_at,
  p.scope_id,
  ts.name AS scope_name,
  sh.site_heard_at,
  sat.scan_saturated,
  sat.scan_floor,
  p.observation_count AS observation_count,
  -- sqlc loses LATERAL nullability; these scalar defaults are ignored when observer_id is NULL.
  po.observer_id AS latest_observer_id,
  o.display_name AS latest_observer_name,
  COALESCE(po.iata, ''::bpchar) AS latest_observer_iata,
  COALESCE(po.path_length_byte, 0::smallint) AS latest_observer_path_length_byte,
  COALESCE(po.hash_size, 0::smallint) AS latest_observer_hash_size,
  COALESCE(po.hop_count, 0::smallint) AS latest_observer_hop_count,
  po.path_bytes AS latest_observer_path_bytes,
  p.raw_payload,
  p.origin_pubkey
FROM page sh
CROSS JOIN saturation sat
JOIN packets p ON p.packet_hash = sh.packet_hash
LEFT JOIN LATERAL (
  SELECT observer_id, iata, path_length_byte, hash_size, hop_count, path_bytes
  FROM packet_observations
  WHERE packet_hash = p.packet_hash
  ORDER BY heard_at DESC
  LIMIT 1
) po ON true
LEFT JOIN observers o ON o.id = po.observer_id
LEFT JOIN transport_scopes ts ON ts.id = p.scope_id
ORDER BY sh.site_heard_at DESC;

-- name: SearchPacketsByHashPrefix :many
-- Packets whose hash falls in [lo, hi). The materialized CTE pins the primary key
-- range scan; otherwise generic plans walk idx_packets_last_heard across the table.
-- IATA filtering is a membership probe, so ordering and the cursor stay on global
-- last_heard_at.
WITH hits AS MATERIALIZED (
  SELECT packet_hash FROM packets
  WHERE packet_hash >= @hash_lo::bytea AND packet_hash < @hash_hi::bytea
)
SELECT
  p.packet_hash,
  p.payload_type,
  COALESCE(CASE
    WHEN p.payload_type = 4 AND jsonb_typeof(p.parsed_payload #> '{appData,name}') = 'string'
      THEN p.parsed_payload #>> '{appData,name}'
    WHEN p.payload_type = 3 AND p.parsed_payload ->> 'type' = 'ACK'
      AND jsonb_typeof(p.parsed_payload -> 'checksum') = 'string'
      AND p.parsed_payload ->> 'checksum' ~ '^[0-9a-fA-F]{8}$'
      THEN 'ACK ' || lower(p.parsed_payload ->> 'checksum')
    WHEN p.payload_type = 9 AND p.parsed_payload ->> 'type' IN ('TRACE', 'PING')
      AND jsonb_typeof(p.parsed_payload -> 'traceTag') = 'string'
      AND p.parsed_payload ->> 'traceTag' ~ '^[0-9a-fA-F]{8}$'
      THEN (p.parsed_payload ->> 'type') || ' ' || lower(p.parsed_payload ->> 'traceTag')
    END, '')::text AS summary,
  p.route_type,
  p.first_heard_at,
  p.last_heard_at,
  p.scope_id,
  ts.name AS scope_name,
  p.observation_count AS observation_count,
  -- sqlc loses LATERAL nullability; these scalar defaults are ignored when observer_id is NULL.
  po.observer_id AS latest_observer_id,
  o.display_name AS latest_observer_name,
  COALESCE(po.iata, ''::bpchar) AS latest_observer_iata,
  COALESCE(po.path_length_byte, 0::smallint) AS latest_observer_path_length_byte,
  COALESCE(po.hash_size, 0::smallint) AS latest_observer_hash_size,
  COALESCE(po.hop_count, 0::smallint) AS latest_observer_hop_count,
  po.path_bytes AS latest_observer_path_bytes,
  p.raw_payload,
  p.origin_pubkey
FROM hits h
JOIN packets p ON p.packet_hash = h.packet_hash
LEFT JOIN LATERAL (
  SELECT observer_id, iata, path_length_byte, hash_size, hop_count, path_bytes
  FROM packet_observations
  WHERE packet_hash = p.packet_hash
  ORDER BY heard_at DESC
  LIMIT 1
) po ON true
LEFT JOIN observers o ON o.id = po.observer_id
LEFT JOIN transport_scopes ts ON ts.id = p.scope_id
WHERE
  (COALESCE(cardinality(@payload_types::smallint[]), 0) = 0 OR p.payload_type = ANY(@payload_types::smallint[]))
  AND (COALESCE(cardinality(@route_types::smallint[]), 0) = 0 OR p.route_type = ANY(@route_types::smallint[]))
  AND (@since_ts::timestamptz IS NULL OR p.first_heard_at >= @since_ts)
  AND (@until_ts::timestamptz IS NULL OR p.first_heard_at <= @until_ts)
  AND (@cursor_ts::timestamptz IS NULL OR p.last_heard_at < @cursor_ts)
  AND (COALESCE(cardinality(@scope_names::text[]), 0) = 0 OR ts.name = ANY(@scope_names::text[]))
  AND (COALESCE(cardinality(@iatas::bpchar[]), 0) = 0 OR EXISTS (
    SELECT 1 FROM packet_observations pi
    WHERE pi.packet_hash = p.packet_hash AND pi.iata = ANY(@iatas::bpchar[])))
ORDER BY p.last_heard_at DESC
LIMIT @page_limit;

-- name: ListPacketsAfterID :many
-- Returns packets with observations after the given observation ID, ordered oldest first.
-- Used for WS reconnect backfill. Pass afterObservationId=0 to start from the beginning.
SELECT
  p.packet_hash,
  p.payload_type,
  COALESCE(CASE
    WHEN p.payload_type = 4 AND jsonb_typeof(p.parsed_payload #> '{appData,name}') = 'string'
      THEN p.parsed_payload #>> '{appData,name}'
    WHEN p.payload_type = 3 AND p.parsed_payload ->> 'type' = 'ACK'
      AND jsonb_typeof(p.parsed_payload -> 'checksum') = 'string'
      AND p.parsed_payload ->> 'checksum' ~ '^[0-9a-fA-F]{8}$'
      THEN 'ACK ' || lower(p.parsed_payload ->> 'checksum')
    WHEN p.payload_type = 9 AND p.parsed_payload ->> 'type' IN ('TRACE', 'PING')
      AND jsonb_typeof(p.parsed_payload -> 'traceTag') = 'string'
      AND p.parsed_payload ->> 'traceTag' ~ '^[0-9a-fA-F]{8}$'
      THEN (p.parsed_payload ->> 'type') || ' ' || lower(p.parsed_payload ->> 'traceTag')
    END, '')::text AS summary,
  p.route_type,
  p.first_heard_at,
  p.last_heard_at,
  p.observation_count AS observation_count,
  po.observer_id AS latest_observer_id,
  o.display_name AS latest_observer_name,
  po.iata AS latest_observer_iata,
  po.path_length_byte AS latest_observer_path_length_byte,
  po.hash_size AS latest_observer_hash_size,
  po.hop_count AS latest_observer_hop_count,
  po.path_bytes AS latest_observer_path_bytes,
  p.raw_payload,
  p.origin_pubkey,
  ts.name AS scope_name
FROM packets p
JOIN packet_observations po ON po.packet_hash = p.packet_hash
LEFT JOIN observers o ON o.id = po.observer_id
LEFT JOIN transport_scopes ts ON ts.id = p.scope_id
WHERE po.id > $1
  AND ($2::smallint = -1 OR p.payload_type = $2::smallint)
  AND ($3::smallint = -1 OR p.route_type = $3::smallint)
  AND (COALESCE(cardinality($4::bpchar[]), 0) = 0 OR po.iata = ANY($4::bpchar[]))
  AND ($5::text = '' OR ts.name = $5::text)
ORDER BY po.id ASC
LIMIT $6;

-- name: DeleteOldPackets :one
-- Deletes one bounded cohort (observations cascade). SKIP LOCKED leaves packets an in-flight
-- observation insert holds. raw_deleted_before tells the rollup which hours lost raw rows.
WITH victims AS MATERIALIZED (
  SELECT vp.packet_hash, vp.last_heard_at FROM packets vp
  WHERE vp.last_heard_at < @cutoff::timestamptz
  ORDER BY vp.last_heard_at, vp.packet_hash
  LIMIT @batch_size::integer
  FOR UPDATE OF vp SKIP LOCKED
), deleted AS (
  DELETE FROM packets dp USING victims v WHERE dp.packet_hash = v.packet_hash
  RETURNING dp.last_heard_at
), mark AS (
  UPDATE analytics_raw_state
  SET raw_deleted_before = GREATEST(raw_deleted_before, (SELECT max(last_heard_at) FROM deleted))
  WHERE EXISTS (SELECT 1 FROM deleted)
)
SELECT count(*) FROM deleted;

-- name: DeleteOldNodes :exec
-- Deletes nodes not seen since the given cutoff. node_iatas and node_neighbors cascade-
-- delete via FK. Excludes nodes referenced by observer_owners.owner_node_id -- that FK has
-- no ON DELETE action, so deleting one directly would fail the whole statement anyway, and
-- an operator manually recorded ownership for that node, so leave it alone even if stale.
-- known_routes.node_ids is a plain UUID[] with no FK; a deleted node's id can be left
-- dangling in old routes there, but ReconfirmTask already prunes stale/ambiguous routes
-- periodically and will clean those up on its own schedule.
DELETE FROM nodes
WHERE last_seen < $1
  AND id NOT IN (SELECT owner_node_id FROM observer_owners WHERE owner_node_id IS NOT NULL);

-- name: DeleteExpiredRoutes :one
-- One batch past retention, keyset after the per-run cursor (the first call passes -infinity, 0).
-- The truncated bound (ms ceiling of the cutoff) drives idx_known_routes_keyset; the exact
-- residual decides membership. + interval 0 keeps the exact cutoff a Filter, so the planner
-- cannot switch to a last_seen index on deployments that still have one.
WITH expired AS (
  SELECT r.iata, r.path_key, date_trunc('milliseconds', r.last_seen, 'UTC') AS ts, r.id
  FROM known_routes r
  WHERE (date_trunc('milliseconds', r.last_seen, 'UTC'), r.id) > (@after_ts::timestamptz, @after_id::bigint)
    AND date_trunc('milliseconds', r.last_seen, 'UTC') < @retention_ceil::timestamptz
    AND r.last_seen + interval '0' < @retention_cutoff::timestamptz
  ORDER BY date_trunc('milliseconds', r.last_seen, 'UTC'), r.id
  LIMIT @batch_size
  FOR UPDATE OF r SKIP LOCKED),
deleted AS (DELETE FROM known_routes kr USING expired e
            WHERE kr.iata = e.iata AND kr.path_key = e.path_key RETURNING 1)
SELECT (SELECT count(*) FROM expired) AS selected,
       (SELECT ts FROM expired ORDER BY ts DESC, id DESC LIMIT 1)::timestamptz AS last_ts,
       coalesce((SELECT id FROM expired ORDER BY ts DESC, id DESC LIMIT 1), 0)::bigint AS last_id;

-- name: DeleteGraceRoutesSlice :one
-- One batch of rarely-seen routes after the cursor, inside a window of at most 6 h below the grace
-- cutoff: candidates without locks, then lock SKIP LOCKED through the pkey (re-checked on the newest
-- version) and delete. unresolved_ts is the earliest candidate left behind; window_end is the bound used.
WITH cand AS MATERIALIZED (
  SELECT r.iata, r.path_key, date_trunc('milliseconds', r.last_seen, 'UTC') AS ts, r.id
  FROM known_routes r
  WHERE (date_trunc('milliseconds', r.last_seen, 'UTC'), r.id) > (@after_ts::timestamptz, @after_id::bigint)
    AND date_trunc('milliseconds', r.last_seen, 'UTC')
          < LEAST(@grace_ceil::timestamptz, sqlc.arg('after_ts')::timestamptz + interval '6 hours')
    AND r.last_seen + interval '0' < @grace_cutoff::timestamptz
    AND r.observation_count < @min_observations::bigint
  ORDER BY date_trunc('milliseconds', r.last_seen, 'UTC'), r.id
  LIMIT @batch_size),
locked AS (
  SELECT r.iata, r.path_key FROM known_routes r
  JOIN cand c ON c.iata = r.iata AND c.path_key = r.path_key
  WHERE r.last_seen < @grace_cutoff::timestamptz
    AND r.observation_count < @min_observations::bigint
  FOR UPDATE OF r SKIP LOCKED),
deleted AS (DELETE FROM known_routes kr USING locked l
            WHERE kr.iata = l.iata AND kr.path_key = l.path_key RETURNING kr.iata, kr.path_key)
SELECT (SELECT count(*) FROM cand) AS candidates,
       (SELECT count(*) FROM deleted) AS deleted,
       (SELECT ts FROM cand ORDER BY ts DESC, id DESC LIMIT 1)::timestamptz AS last_ts,
       coalesce((SELECT id FROM cand ORDER BY ts DESC, id DESC LIMIT 1), 0)::bigint AS last_id,
       (SELECT min(c.ts) FROM cand c
         WHERE NOT EXISTS (SELECT 1 FROM deleted d WHERE d.iata = c.iata AND d.path_key = c.path_key))::timestamptz
         AS unresolved_ts,
       LEAST(@grace_ceil::timestamptz, sqlc.arg('after_ts')::timestamptz + interval '6 hours')::timestamptz AS window_end;

-- name: GetBackgroundState :one
SELECT value FROM background_state WHERE key = @key;

-- name: GetBackgroundStateAge :one
-- A state with its age on the database clock: how long since its writer last saved it.
SELECT value, extract(epoch FROM statement_timestamp() - updated_at)::float8 AS age_seconds FROM background_state WHERE key = @key;

-- name: UpsertBackgroundState :exec
INSERT INTO background_state (key, value, updated_at) VALUES (@key, @value, now())
ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = now();

-- name: DeleteOldChannelIATAs :exec
-- Keeps the channel IATA filter in step with packet retention.
DELETE FROM channel_iatas WHERE last_heard < $1;

-- name: DeleteOldTraceIATAs :exec
-- Keeps the trace IATA filter in step with packet retention.
DELETE FROM trace_iatas WHERE last_heard < $1;

-- ============================================================
-- PACKET OBSERVATIONS
-- ============================================================

-- name: InsertObservation :one
-- Bumps packets.observation_count and moves the packet's site row forward only for a new row; a duplicate
-- returns the current count and writes nothing.
WITH ins AS (
INSERT INTO packet_observations (
  packet_hash,
  observer_id,
  iata,
  heard_at,
  path_length_byte,
  hash_size,
  hop_count,
  path_bytes,
  rssi,
  snr,
  propagation_time_ms,
  radio_freq_mhz,
  spread_factor,
  bandwidth_khz,
  coding_rate,
  source_broker,
  payload_type,
  airtime_ms
) VALUES (
  $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18
)
ON CONFLICT (packet_hash, observer_id) DO NOTHING
RETURNING packet_hash, iata, heard_at
), bump AS (
  UPDATE packets p SET observation_count = p.observation_count + 1
  FROM ins WHERE p.packet_hash = ins.packet_hash
  RETURNING p.packet_hash, p.observation_count, p.payload_type, p.route_type, p.scope_id, p.first_heard_at
), site AS (
  -- The packet's row at this site moves only forward in time; a re-send changes nothing.
  INSERT INTO packet_sites (packet_hash, iata, site_heard_at, first_heard_at, payload_type, route_type, scope_id)
  SELECT b.packet_hash, i.iata, i.heard_at, b.first_heard_at, b.payload_type, b.route_type, b.scope_id
  FROM ins i JOIN bump b USING (packet_hash)
  ON CONFLICT (packet_hash, iata) DO UPDATE SET site_heard_at = EXCLUDED.site_heard_at
     WHERE packet_sites.site_heard_at < EXCLUDED.site_heard_at
)
SELECT EXISTS (SELECT 1 FROM ins) AS inserted,
       COALESCE((SELECT b.observation_count FROM bump b),
                (SELECT pk.observation_count FROM packets pk WHERE pk.packet_hash = $1), 0)::bigint AS observation_count;

-- name: InsertObservationUnsited :one
-- InsertObservation without the site row: the fallback when that statement fails. The caller marks the site
-- read model untrusted; its reconcile adds the row.
WITH ins AS (
INSERT INTO packet_observations (
  packet_hash,
  observer_id,
  iata,
  heard_at,
  path_length_byte,
  hash_size,
  hop_count,
  path_bytes,
  rssi,
  snr,
  propagation_time_ms,
  radio_freq_mhz,
  spread_factor,
  bandwidth_khz,
  coding_rate,
  source_broker,
  payload_type,
  airtime_ms
) VALUES (
  $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18
)
ON CONFLICT (packet_hash, observer_id) DO NOTHING
RETURNING packet_hash
), bump AS (
  UPDATE packets p SET observation_count = p.observation_count + 1
  FROM ins WHERE p.packet_hash = ins.packet_hash
  RETURNING p.observation_count
)
SELECT EXISTS (SELECT 1 FROM ins) AS inserted,
       COALESCE((SELECT b.observation_count FROM bump b),
                (SELECT pk.observation_count FROM packets pk WHERE pk.packet_hash = $1), 0)::bigint AS observation_count;

-- name: FillObservationSignal :one
-- Gives a stored observation the rssi and snr it lacks from another broker's copy of the same hearing (same
-- path); some brokers strip them. A stored value is never replaced. Run after the insert reported a duplicate,
-- as its own statement, so it sees a row a racing copy has just committed. No row: nothing was missing.
WITH prev AS (
  SELECT po.id, po.rssi, po.snr, po.heard_at
  FROM packet_observations po
  WHERE po.packet_hash = @packet_hash AND po.observer_id = @observer_id
    AND po.path_length_byte = @path_length_byte AND po.path_bytes IS NOT DISTINCT FROM @path_bytes
    AND ((po.rssi IS NULL AND sqlc.narg(rssi)::smallint IS NOT NULL)
      OR (po.snr IS NULL AND sqlc.narg(snr)::real IS NOT NULL))
  FOR UPDATE
), upd AS (
  UPDATE packet_observations po
  SET rssi = COALESCE(po.rssi, sqlc.narg(rssi)::smallint), snr = COALESCE(po.snr, sqlc.narg(snr)::real)
  FROM prev WHERE po.id = prev.id
  RETURNING po.rssi, po.snr
)
SELECT prev.heard_at, prev.rssi AS old_rssi, prev.snr AS old_snr, upd.rssi, upd.snr
FROM prev CROSS JOIN upd;

-- name: ListObservationsForPacket :many
SELECT po.*, o.display_name AS observer_name
FROM packet_observations po
LEFT JOIN observers o ON o.id = po.observer_id
WHERE po.packet_hash = $1
ORDER BY po.heard_at ASC;

-- ============================================================
-- NODES
-- ============================================================

-- name: UpsertNode :one
INSERT INTO nodes (public_key, node_type, name, latitude, longitude, location_source, last_advert_at, last_seen, radio_freq_mhz, radio_sf, radio_bw_khz, device_clock_drift_seconds)
VALUES (@public_key, @node_type, @name, @latitude, @longitude, CASE WHEN @latitude::double precision IS NOT NULL THEN 'advert' END, NOW(), NOW(), @radio_freq_mhz, @radio_sf, @radio_bw_khz, @device_clock_drift_seconds)
ON CONFLICT (public_key) DO UPDATE SET
  node_type       = EXCLUDED.node_type,
  name            = COALESCE(EXCLUDED.name, nodes.name),
  latitude        = CASE WHEN @clear_location::bool THEN NULL ELSE COALESCE(EXCLUDED.latitude, nodes.latitude) END,
  longitude       = CASE WHEN @clear_location::bool THEN NULL ELSE COALESCE(EXCLUDED.longitude, nodes.longitude) END,
  location_source = CASE WHEN @clear_location::bool THEN NULL WHEN EXCLUDED.latitude IS NOT NULL THEN 'advert' ELSE nodes.location_source END,
  last_advert_at  = NOW(),
  last_seen       = NOW(),
  radio_freq_mhz  = EXCLUDED.radio_freq_mhz,
  radio_sf        = EXCLUDED.radio_sf,
  radio_bw_khz    = EXCLUDED.radio_bw_khz,
  prev_clock_drift_seconds = nodes.device_clock_drift_seconds,
  device_clock_drift_seconds = EXCLUDED.device_clock_drift_seconds
RETURNING *;

-- name: RecordClockDrift :exec
-- Keep 16 adverts, including the INSERT's row. Sibling CTEs share a snapshot:
-- the table scan alone cannot see the new row. A conflict returns no extra row.
WITH ins AS (
    INSERT INTO node_clock_drifts (node_id, advert_at, drift_seconds) VALUES (@node_id, now(), @drift_seconds)
    ON CONFLICT (node_id, advert_at) DO NOTHING
    RETURNING advert_at
), recent AS (
    SELECT advert_at FROM node_clock_drifts WHERE node_id = @node_id
    UNION ALL SELECT advert_at FROM ins
)
DELETE FROM node_clock_drifts x
WHERE x.node_id = @node_id
  AND x.advert_at < (SELECT advert_at FROM recent ORDER BY advert_at DESC OFFSET 15 LIMIT 1);

-- name: SetNodeMultibytePaths :exec
UPDATE nodes SET supports_multibyte_paths = TRUE
WHERE id = $1 AND supports_multibyte_paths = FALSE;

-- name: SetNodeMultibyteTraces :exec
UPDATE nodes SET supports_multibyte_traces = TRUE
WHERE id = $1 AND supports_multibyte_traces = FALSE;

-- name: SetNodeDefaultScope :exec
UPDATE nodes SET default_scope_id = $2 WHERE id = $1;

-- name: GetNodeByID :one
SELECT n.*, ts.name AS default_scope_name,
  EXISTS (SELECT 1 FROM observers o WHERE o.public_key = n.public_key) AS is_observer,
  (EXISTS (SELECT 1 FROM polling_claims c WHERE c.observer_public_key = n.public_key) OR EXISTS (SELECT 1 FROM polling_foreign_claims fc WHERE fc.observer_public_key = n.public_key) OR EXISTS (SELECT 1 FROM repeater_readings lr WHERE lr.observer_public_key = n.public_key AND lr.foreign_source AND lr.received_at > now() - interval '24 hours'))::boolean AS is_poller,
  EXISTS (SELECT 1 FROM polling_foreign_claims fc WHERE fc.observer_public_key = n.public_key) AS is_foreign_poller,
  -- Readings and no claim of either kind, as an observer in local mode sends.
  (NOT EXISTS (SELECT 1 FROM polling_claims c WHERE c.observer_public_key = n.public_key) AND NOT EXISTS (SELECT 1 FROM polling_foreign_claims fc WHERE fc.observer_public_key = n.public_key) AND EXISTS (SELECT 1 FROM repeater_readings lr WHERE lr.observer_public_key = n.public_key AND lr.foreign_source AND lr.received_at > now() - interval '24 hours'))::boolean AS is_local_poller,
  (SELECT o.id FROM observers o WHERE o.public_key = n.public_key LIMIT 1) AS observer_id,
  (SELECT json_agg(json_build_object('iata', ni.iata, 'lastHeard', (extract(epoch from ni.last_heard) * 1000)::bigint) ORDER BY ni.last_heard DESC)
   FROM node_iatas ni WHERE ni.node_id = n.id) AS iatas,
  (SELECT COUNT(DISTINCT nn.neighbor_id) FROM node_neighbors nn WHERE nn.node_id = n.id)::bigint AS known_neighbor_count,
  -- The most recently checked source wins when group sites list the same repeater.
  (SELECT m.data || jsonb_build_object('fetchedAt', (extract(epoch from s.checked_at) * 1000)::bigint)
   FROM meshmapper_repeaters m JOIN meshmapper_repeater_sources s ON s.source = m.source
   WHERE m.public_key = n.public_key AND s.checked_at IS NOT NULL
   ORDER BY s.checked_at DESC LIMIT 1)::jsonb AS meshmapper
FROM nodes n
LEFT JOIN transport_scopes ts ON ts.id = n.default_scope_id
WHERE n.id = $1;

-- name: GetNodesByIDs :many
SELECT id, public_key, name, latitude, longitude
FROM nodes
WHERE id = ANY($1::uuid[]);

-- name: GetNodeByPubkey :one
SELECT id FROM nodes WHERE public_key = $1;

-- name: GetNodesByPubkeys :many
SELECT id, public_key, name, latitude, longitude
FROM nodes
WHERE public_key = ANY(@pubkeys::bytea[]);

-- name: ListNodes :many
-- Limit the filtered node page before enriching IATA membership and neighbours.
WITH page AS (
SELECT n.id, n.public_key, n.node_type, n.name, n.latitude, n.longitude, n.last_seen,
  n.radio_freq_mhz, n.radio_sf, n.radio_bw_khz, ts.name AS default_scope_name
FROM nodes n
LEFT JOIN transport_scopes ts ON ts.id = n.default_scope_id
WHERE
  ($1 = 0 OR n.node_type = $1)
  AND (COALESCE(cardinality($2::bpchar[]), 0) = 0 OR n.id IN (SELECT node_id FROM node_iatas WHERE iata = ANY($2::bpchar[])))
  AND (
    $3::text = 'any'
    OR ($3::text = 'true' AND n.supports_multibyte_paths = TRUE)
    OR ($3::text = 'false' AND n.supports_multibyte_paths = FALSE)
  )
  AND (
    $4::text = 'any'
    OR ($4::text = 'true' AND n.supports_multibyte_traces = TRUE)
    OR ($4::text = 'false' AND n.supports_multibyte_traces = FALSE)
  )
  AND ($5::bytea IS NULL OR n.public_key = $5)
  AND ($6 = '' OR n.name ILIKE '%' || $6 || '%')
  AND (n.last_seen, n.id) < ($7::timestamptz, $12::uuid)
  AND ($9::text = '' OR ts.name = $9::text)
  AND ($11::text = '' OR encode(n.public_key, 'hex') ILIKE $11 || '%')
  AND (
    $13::text = 'any'
    OR ($13::text = 'true' AND (EXISTS (SELECT 1 FROM polling_claims c WHERE c.observer_public_key = n.public_key) OR EXISTS (SELECT 1 FROM polling_foreign_claims fc WHERE fc.observer_public_key = n.public_key) OR EXISTS (SELECT 1 FROM repeater_readings lr WHERE lr.observer_public_key = n.public_key AND lr.foreign_source AND lr.received_at > now() - interval '24 hours')))
    OR ($13::text = 'false' AND NOT (EXISTS (SELECT 1 FROM polling_claims c WHERE c.observer_public_key = n.public_key) OR EXISTS (SELECT 1 FROM polling_foreign_claims fc WHERE fc.observer_public_key = n.public_key) OR EXISTS (SELECT 1 FROM repeater_readings lr WHERE lr.observer_public_key = n.public_key AND lr.foreign_source AND lr.received_at > now() - interval '24 hours')))
  )
ORDER BY n.last_seen DESC, n.id DESC
LIMIT $8
)
SELECT n.id, n.public_key, n.node_type, n.name, n.latitude, n.longitude, n.last_seen,
  n.radio_freq_mhz, n.radio_sf, n.radio_bw_khz, n.default_scope_name,
  (SELECT json_agg(json_build_object('iata', ni.iata, 'lastHeard', (extract(epoch from ni.last_heard) * 1000)::bigint) ORDER BY ni.last_heard DESC)
   FROM node_iatas ni WHERE ni.node_id = n.id) AS iatas,
  EXISTS (SELECT 1 FROM observers o WHERE o.public_key = n.public_key) AS is_observer,
  (EXISTS (SELECT 1 FROM polling_claims c WHERE c.observer_public_key = n.public_key) OR EXISTS (SELECT 1 FROM polling_foreign_claims fc WHERE fc.observer_public_key = n.public_key) OR EXISTS (SELECT 1 FROM repeater_readings lr WHERE lr.observer_public_key = n.public_key AND lr.foreign_source AND lr.received_at > now() - interval '24 hours'))::boolean AS is_poller,
  EXISTS (SELECT 1 FROM polling_foreign_claims fc WHERE fc.observer_public_key = n.public_key) AS is_foreign_poller,
  -- Readings and no claim of either kind, as an observer in local mode sends.
  (NOT EXISTS (SELECT 1 FROM polling_claims c WHERE c.observer_public_key = n.public_key) AND NOT EXISTS (SELECT 1 FROM polling_foreign_claims fc WHERE fc.observer_public_key = n.public_key) AND EXISTS (SELECT 1 FROM repeater_readings lr WHERE lr.observer_public_key = n.public_key AND lr.foreign_source AND lr.received_at > now() - interval '24 hours'))::boolean AS is_local_poller,
  (SELECT o.id FROM observers o WHERE o.public_key = n.public_key LIMIT 1) AS observer_id,
  (SELECT COUNT(DISTINCT nn.neighbor_id) FROM node_neighbors nn WHERE nn.node_id = n.id)::bigint AS known_neighbor_count,
  (CASE WHEN $10::bool THEN
    (SELECT COALESCE(array_agg(DISTINCT nn.neighbor_id), '{}'::uuid[]) FROM node_neighbors nn WHERE nn.node_id = n.id)
  ELSE NULL END)::uuid[] AS neighbor_ids
FROM page n
ORDER BY n.last_seen DESC, n.id DESC;

-- name: ListNodesSorted :many
-- ListNodes by name, type, neighbour count or last seen, keyset-paged, in the web table's order: unnamed
-- nodes last, unknown types after sensor, ties newest first (last seen ties by id).
WITH counts AS MATERIALIZED (
  SELECT nn.node_id, count(DISTINCT nn.neighbor_id)::bigint AS k
  FROM node_neighbors nn
  WHERE @sort::text = 'neighbors'
  GROUP BY nn.node_id
), keyed AS (
SELECT n.id, n.public_key, n.node_type, n.name, n.latitude, n.longitude, n.last_seen,
  n.radio_freq_mhz, n.radio_sf, n.radio_bw_khz, ts.name AS default_scope_name,
  (CASE WHEN @sort::text = 'name' AND coalesce(n.name, '') = '' THEN 1 ELSE 0 END)::int AS k_null,
  (CASE WHEN @sort::text = 'name' THEN coalesce(n.name, '') ELSE '' END)::text COLLATE natural_text AS k_text,
  (CASE @sort::text
     WHEN 'type' THEN CASE WHEN n.node_type BETWEEN 1 AND 4 THEN n.node_type ELSE 5 END::bigint
     WHEN 'neighbors' THEN coalesce(c.k, 0)
     WHEN 'lastSeen' THEN (extract(epoch FROM n.last_seen) * 1000000)::bigint
     ELSE 0 END
   * CASE WHEN @descending::bool THEN -1 ELSE 1 END)::bigint AS k_num,
  (-(extract(epoch FROM n.last_seen) * 1000000))::bigint AS k_seen
FROM nodes n
LEFT JOIN transport_scopes ts ON ts.id = n.default_scope_id
LEFT JOIN counts c ON c.node_id = n.id
WHERE
  (@node_type::smallint = 0 OR n.node_type = @node_type::smallint)
  AND (COALESCE(cardinality(@iatas::bpchar[]), 0) = 0 OR n.id IN (SELECT node_id FROM node_iatas WHERE iata = ANY(@iatas::bpchar[])))
  AND (
    @multibyte_paths::text = 'any'
    OR (@multibyte_paths::text = 'true' AND n.supports_multibyte_paths = TRUE)
    OR (@multibyte_paths::text = 'false' AND n.supports_multibyte_paths = FALSE)
  )
  AND (
    @multibyte_traces::text = 'any'
    OR (@multibyte_traces::text = 'true' AND n.supports_multibyte_traces = TRUE)
    OR (@multibyte_traces::text = 'false' AND n.supports_multibyte_traces = FALSE)
  )
  AND (sqlc.narg(pubkey)::bytea IS NULL OR n.public_key = sqlc.narg(pubkey)::bytea)
  AND (@name::text = '' OR n.name ILIKE '%' || @name::text || '%')
  AND (@scope::text = '' OR ts.name = @scope::text)
  AND (@pubkey_prefix::text = '' OR encode(n.public_key, 'hex') ILIKE @pubkey_prefix::text || '%')
  AND (
    @poller::text = 'any'
    OR (@poller::text = 'true' AND (EXISTS (SELECT 1 FROM polling_claims c WHERE c.observer_public_key = n.public_key) OR EXISTS (SELECT 1 FROM polling_foreign_claims fc WHERE fc.observer_public_key = n.public_key) OR EXISTS (SELECT 1 FROM repeater_readings lr WHERE lr.observer_public_key = n.public_key AND lr.foreign_source AND lr.received_at > now() - interval '24 hours')))
    OR (@poller::text = 'false' AND NOT (EXISTS (SELECT 1 FROM polling_claims c WHERE c.observer_public_key = n.public_key) OR EXISTS (SELECT 1 FROM polling_foreign_claims fc WHERE fc.observer_public_key = n.public_key) OR EXISTS (SELECT 1 FROM repeater_readings lr WHERE lr.observer_public_key = n.public_key AND lr.foreign_source AND lr.received_at > now() - interval '24 hours')))
  )
), page AS (
SELECT * FROM keyed
WHERE NOT @has_cursor::bool
  OR k_null > @cursor_null::int
  OR (k_null = @cursor_null::int AND (
    (@descending::bool AND k_text < @cursor_text::text)
    OR (NOT @descending::bool AND k_text > @cursor_text::text)
    OR (k_text = @cursor_text::text AND (
      k_num > @cursor_num::bigint OR (k_num = @cursor_num::bigint AND (
        k_seen > @cursor_seen::bigint OR (k_seen = @cursor_seen::bigint AND id > @cursor_id::uuid)))))))
ORDER BY k_null,
  CASE WHEN NOT @descending::bool THEN k_text END,
  CASE WHEN @descending::bool THEN k_text END DESC,
  k_num, k_seen, id
LIMIT @row_limit
)
SELECT n.id, n.public_key, n.node_type, n.name, n.latitude, n.longitude, n.last_seen,
  n.radio_freq_mhz, n.radio_sf, n.radio_bw_khz, n.default_scope_name, n.k_null, n.k_text::text AS k_text, n.k_num, n.k_seen,
  (SELECT json_agg(json_build_object('iata', ni.iata, 'lastHeard', (extract(epoch from ni.last_heard) * 1000)::bigint) ORDER BY ni.last_heard DESC)
   FROM node_iatas ni WHERE ni.node_id = n.id) AS iatas,
  EXISTS (SELECT 1 FROM observers o WHERE o.public_key = n.public_key) AS is_observer,
  (EXISTS (SELECT 1 FROM polling_claims c WHERE c.observer_public_key = n.public_key) OR EXISTS (SELECT 1 FROM polling_foreign_claims fc WHERE fc.observer_public_key = n.public_key) OR EXISTS (SELECT 1 FROM repeater_readings lr WHERE lr.observer_public_key = n.public_key AND lr.foreign_source AND lr.received_at > now() - interval '24 hours'))::boolean AS is_poller,
  EXISTS (SELECT 1 FROM polling_foreign_claims fc WHERE fc.observer_public_key = n.public_key) AS is_foreign_poller,
  -- Readings and no claim of either kind, as an observer in local mode sends.
  (NOT EXISTS (SELECT 1 FROM polling_claims c WHERE c.observer_public_key = n.public_key) AND NOT EXISTS (SELECT 1 FROM polling_foreign_claims fc WHERE fc.observer_public_key = n.public_key) AND EXISTS (SELECT 1 FROM repeater_readings lr WHERE lr.observer_public_key = n.public_key AND lr.foreign_source AND lr.received_at > now() - interval '24 hours'))::boolean AS is_local_poller,
  (SELECT o.id FROM observers o WHERE o.public_key = n.public_key LIMIT 1) AS observer_id,
  (SELECT COUNT(DISTINCT nn.neighbor_id) FROM node_neighbors nn WHERE nn.node_id = n.id)::bigint AS known_neighbor_count,
  (CASE WHEN @include_neighbors::bool THEN
    (SELECT COALESCE(array_agg(DISTINCT nn.neighbor_id), '{}'::uuid[]) FROM node_neighbors nn WHERE nn.node_id = n.id)
  ELSE NULL END)::uuid[] AS neighbor_ids
FROM page n
ORDER BY n.k_null,
  CASE WHEN NOT @descending::bool THEN n.k_text END,
  CASE WHEN @descending::bool THEN n.k_text END DESC,
  n.k_num, n.k_seen, n.id;

-- name: ListNodeObservations :many
-- Newest packet first (first_heard_at, then hash), then its newest observation: walks idx_packets_origin and
-- probes each packet's observations, so a page costs its own rows, not the node's history.
-- @cursor is the previous page's last observation id (0 starts at the top); its packet gives its place in this
-- order. A cursor whose observation is gone matches nothing, which ends the list.
WITH cur AS (
  SELECT cp.first_heard_at, cp.packet_hash
  FROM packet_observations co
  JOIN packets cp ON cp.packet_hash = co.packet_hash
  WHERE co.id = @cursor::bigint
)
SELECT po.id, encode(po.packet_hash, 'hex') AS packet_hash_hex,
  p.payload_type, po.iata, po.heard_at, po.rssi, po.snr, po.hop_count
FROM packets p
JOIN packet_observations po ON po.packet_hash = p.packet_hash
WHERE p.origin_pubkey = (SELECT n.public_key FROM nodes n WHERE n.id = @node_id)
  AND p.first_heard_at <= CASE WHEN @cursor::bigint = 0 THEN 'infinity'::timestamptz
                               ELSE (SELECT c.first_heard_at FROM cur c) END
  AND (@cursor::bigint = 0
       OR p.first_heard_at < (SELECT c.first_heard_at FROM cur c)
       OR p.packet_hash < (SELECT c.packet_hash FROM cur c)
       OR (p.packet_hash = (SELECT c.packet_hash FROM cur c) AND po.id < @cursor::bigint))
ORDER BY p.first_heard_at DESC, p.packet_hash DESC, po.id DESC
LIMIT @row_limit;

-- name: GetNodePublicKey :one
SELECT public_key FROM nodes WHERE id = $1;

-- name: GetNodeActivityHourly :many
-- Hours before @tail_start come from the rollup; later ones aren't rolled yet and read raw rows, found through
-- the node's packets first heard in [@packet_from, @packet_until) and through its older packets heard again
-- since @late_from. Each branch reads one range of an (origin_pubkey, time) index, and no packet is in both.
WITH src AS (
  SELECT a.hour AS t, a.observations, a.snr_sum, a.snr_n, a.rssi_sum, a.rssi_n, a.hop_sum, a.hop_n
  FROM analytics_hourly_node_activity a
  WHERE a.origin_pubkey = @origin_pubkey::bytea
    AND a.hour >= @since::timestamptz AND a.hour < LEAST(@until::timestamptz, @tail_start::timestamptz)
  UNION ALL
  SELECT po.heard_at, 1::bigint, s.snr::double precision, (s.snr IS NOT NULL)::int::bigint,
         s.rssi::bigint, (s.rssi IS NOT NULL)::int::bigint, po.hop_count::bigint, 1::bigint
  FROM packets p
  JOIN packet_observations po ON po.packet_hash = p.packet_hash
  CROSS JOIN LATERAL (SELECT CASE WHEN NOT (COALESCE(po.rssi, 0) = 0 AND COALESCE(po.snr, 0) = 0) THEN po.snr END AS snr,
                             CASE WHEN NOT (COALESCE(po.rssi, 0) = 0 AND COALESCE(po.snr, 0) = 0) THEN po.rssi END AS rssi) s
  WHERE p.origin_pubkey = @origin_pubkey::bytea
    AND p.first_heard_at >= @packet_from::timestamptz AND p.first_heard_at < @packet_until::timestamptz
    AND po.heard_at >= GREATEST(@since::timestamptz, @tail_start::timestamptz) AND po.heard_at < @until::timestamptz
  UNION ALL
  SELECT lo.heard_at, 1::bigint, ls.snr::double precision, (ls.snr IS NOT NULL)::int::bigint,
         ls.rssi::bigint, (ls.rssi IS NOT NULL)::int::bigint, lo.hop_count::bigint, 1::bigint
  FROM packets lp
  JOIN packet_observations lo ON lo.packet_hash = lp.packet_hash
  CROSS JOIN LATERAL (SELECT CASE WHEN NOT (COALESCE(lo.rssi, 0) = 0 AND COALESCE(lo.snr, 0) = 0) THEN lo.snr END AS snr,
                             CASE WHEN NOT (COALESCE(lo.rssi, 0) = 0 AND COALESCE(lo.snr, 0) = 0) THEN lo.rssi END AS rssi) ls
  WHERE lp.origin_pubkey = @origin_pubkey::bytea
    AND lp.last_heard_at >= @late_from::timestamptz AND lp.first_heard_at < @packet_from::timestamptz
    AND lo.heard_at >= GREATEST(@since::timestamptz, @tail_start::timestamptz) AND lo.heard_at < @until::timestamptz
)
SELECT
  date_trunc('hour', t, 'UTC')::timestamptz AS bucket,
  SUM(observations)::bigint AS observations,
  COALESCE(SUM(snr_sum), 0)::double precision AS snr_sum,
  SUM(snr_n)::bigint AS snr_n,
  COALESCE(SUM(rssi_sum), 0)::bigint AS rssi_sum,
  SUM(rssi_n)::bigint AS rssi_n,
  SUM(hop_sum)::bigint AS hop_sum,
  SUM(hop_n)::bigint AS hop_n
FROM src
GROUP BY 1
ORDER BY 1;

-- name: GetNodeActivityPackets :one
-- How many distinct packets a node originated were heard in [@since, @until) and when one last was, from raw rows.
-- @late_from and @packet_until widen the packet bounds by the ingest clamp; the hearings decide.
SELECT count(*)::bigint AS packets, max(h.heard_at)::timestamptz AS last_heard_at
FROM packets p
CROSS JOIN LATERAL (SELECT max(po.heard_at) AS heard_at FROM packet_observations po
                    WHERE po.packet_hash = p.packet_hash
                      AND po.heard_at >= @since::timestamptz AND po.heard_at < @until::timestamptz) h
WHERE p.origin_pubkey = @origin_pubkey::bytea
  AND p.last_heard_at >= @late_from::timestamptz AND p.first_heard_at < @packet_until::timestamptz
  AND h.heard_at IS NOT NULL;

-- name: GetNodeLatestPacket :one
-- The node's most recently first-heard packet, one probe of idx_packets_origin.
SELECT encode(p.packet_hash, 'hex') AS packet_hash_hex, GREATEST(p.first_heard_at, p.last_heard_at)::timestamptz AS heard_at
FROM packets p
WHERE p.origin_pubkey = @origin_pubkey::bytea
ORDER BY p.first_heard_at DESC
LIMIT 1;

-- ============================================================
-- NODE IATAS
-- ============================================================

-- name: UpsertNodeIATA :exec
INSERT INTO node_iatas (node_id, iata, last_heard, observation_count)
VALUES ($1, $2, NOW(), 1)
ON CONFLICT (node_id, iata) DO UPDATE SET
  last_heard        = NOW(),
  observation_count = node_iatas.observation_count + 1;

-- name: UpsertNodeShortID :exec
INSERT INTO node_short_ids (node_id, iata, prefix_4)
VALUES ($1, $2, $3)
ON CONFLICT (node_id, iata) DO NOTHING;

-- ============================================================
-- CHANNELS
-- ============================================================

-- name: UpsertChannel :one
-- Upsert a keyed channel by (hash, key_fingerprint). Returns the channel row. A NULL fingerprint never matches that key,
-- so the store sends hash-only records (key unknown) to UpsertChannelHashOnly or UpsertChannelHashOnlyNamed.
INSERT INTO channels (channel_hash, key_fingerprint, name, hashtag, is_hashtag, key_known, last_seen)
VALUES ($1, $2::bytea, $3, $4, $5, ($2 IS NOT NULL), NOW())
ON CONFLICT (channel_hash, key_fingerprint) DO UPDATE SET
  last_seen     = NOW(),
  name          = COALESCE(EXCLUDED.name, channels.name)
RETURNING *;

-- name: UpsertChannelHashOnly :one
INSERT INTO channels (channel_hash, last_seen)
VALUES ($1, NOW())
ON CONFLICT (channel_hash) WHERE key_fingerprint IS NULL DO UPDATE SET
  last_seen = NOW()
RETURNING id;

-- name: UpsertChannelHashOnlyNamed :one
-- UpsertChannel for a hash-only channel heard with a name or hashtag: the hash-only conflict target, and
-- UpsertChannel's insert and conflict update.
INSERT INTO channels (channel_hash, name, hashtag, is_hashtag, key_known, last_seen)
VALUES (sqlc.arg(channel_hash), sqlc.narg(name), sqlc.narg(hashtag), sqlc.arg(is_hashtag), false, NOW())
ON CONFLICT (channel_hash) WHERE key_fingerprint IS NULL DO UPDATE SET
  last_seen = NOW(),
  name      = COALESCE(EXCLUDED.name, channels.name)
RETURNING id;

-- name: ListChannelIDs :many
-- Every channel key and its id, preloaded at boot for the ingest write-through.
SELECT id, channel_hash, key_fingerprint FROM channels;

-- name: TouchChannel :one
-- Write-through for a cached keyed channel: the UpsertChannel conflict update, by id.
-- No row (deleted or re-keyed since cached) sends the caller back to UpsertChannel.
UPDATE channels SET
  last_seen = NOW(),
  name      = COALESCE(sqlc.narg(name), name)
WHERE id = sqlc.arg(id) AND channel_hash = sqlc.arg(channel_hash) AND key_fingerprint = sqlc.arg(key_fingerprint)
RETURNING id;

-- name: TouchChannelHashOnly :one
-- Write-through for a cached hash-only channel: the UpsertChannelHashOnly conflict update, by id.
UPDATE channels SET last_seen = NOW()
WHERE id = sqlc.arg(id) AND channel_hash = sqlc.arg(channel_hash) AND key_fingerprint IS NULL
RETURNING id;

-- name: ListUndecryptedGroupTextPackets :many
-- Returns GRP_TXT packets (payload_type=5) never successfully decrypted. Used after boot to
-- retry decryption against the current keystore for packets whose channel key was only added
-- to the config after they'd already been ingested -- see
-- internal/ingest.DecryptBackfill.
SELECT packet_hash, raw_payload FROM packets
WHERE payload_type = 5 AND decrypted IS NOT TRUE;

-- name: ListUndecryptedGroupTextPacketsByHash :many
-- Like ListUndecryptedGroupTextPackets, limited to channels that just gained a key.
SELECT packet_hash, raw_payload FROM packets
WHERE payload_type = 5 AND decrypted IS NOT TRUE AND channel_hash = ANY(@hashes::bytea[]);

-- name: DeleteChannelConfigScopes :exec
DELETE FROM channel_config_scopes;

-- name: AddChannelConfigScopes :exec
-- An empty region places the channel Beacon-wide.
INSERT INTO channel_config_scopes (key_fingerprint, region_slug)
SELECT unnest(@fingerprints::bytea[]), NULLIF(unnest(@regions::text[]), '');

-- name: UpsertChannelIATA :exec
-- Refreshes at most hourly so repeat hears don't churn the row.
INSERT INTO channel_iatas (channel_hash, iata, last_heard)
VALUES ($1, $2, $3)
ON CONFLICT (channel_hash, iata) DO UPDATE SET
  last_heard = EXCLUDED.last_heard
WHERE EXCLUDED.last_heard > channel_iatas.last_heard + INTERVAL '1 hour';

-- name: RecordTrace :exec
-- One hearing of a TRACE packet: trace_iatas refreshes at most hourly and the tag's heard
-- window widens (the first hearing replaces the packet's provisional times). Packet counts
-- and payloads come from UpsertPacket.
WITH iata AS (
  INSERT INTO trace_iatas (trace_tag, iata, last_heard)
  VALUES (@trace_tag, @iata, @heard_at)
  ON CONFLICT (trace_tag, iata) DO UPDATE SET
    last_heard = EXCLUDED.last_heard
  WHERE EXCLUDED.last_heard > trace_iatas.last_heard + INTERVAL '1 hour'
)
INSERT INTO trace_tags (trace_tag, first_heard_at, last_heard_at, heard)
VALUES (@trace_tag, @heard_at, @heard_at, true)
ON CONFLICT (trace_tag) DO UPDATE SET
  first_heard_at = CASE WHEN trace_tags.heard THEN LEAST(trace_tags.first_heard_at, EXCLUDED.first_heard_at)
                        ELSE EXCLUDED.first_heard_at END,
  last_heard_at  = CASE WHEN trace_tags.heard THEN GREATEST(trace_tags.last_heard_at, EXCLUDED.last_heard_at)
                        ELSE EXCLUDED.last_heard_at END,
  heard          = true;

-- name: DeleteOldTraceTags :exec
DELETE FROM trace_tags WHERE last_heard_at < $1;

-- name: ListChannels :many
-- Channels ordered by last seen, optionally filtered by hash and/or IATAs.
-- A channel belongs to an IATA when MeshMapper lists it there or config scopes it
-- to a region containing it (or Beacon-wide). NULL hash / empty array / NULL key_known skip those filters.
-- Pass cursor=0 to start from the beginning (cursor is last_seen epoch ms).
SELECT c.* FROM channels c
WHERE (@channel_hash::bytea IS NULL OR c.channel_hash = @channel_hash)
  AND (COALESCE(cardinality(@iatas::bpchar[]), 0) = 0
    OR EXISTS (SELECT 1 FROM meshmapper_channel_members m
      WHERE m.key_fingerprint = c.key_fingerprint AND m.iata::bpchar = ANY(@iatas::bpchar[]))
    OR EXISTS (SELECT 1 FROM channel_config_scopes s
      WHERE s.key_fingerprint = c.key_fingerprint AND (s.region_slug IS NULL OR s.region_slug IN (
        SELECT r.slug FROM regions r JOIN region_iatas ri ON ri.region_id = r.id
        WHERE ri.iata = ANY(@iatas::bpchar[])))))
  AND (sqlc.narg(key_known)::boolean IS NULL OR COALESCE(c.key_known, false) = sqlc.narg(key_known))
  AND (@cursor_ts::timestamptz IS NULL OR c.last_seen < @cursor_ts)
ORDER BY c.last_seen DESC, c.id DESC
LIMIT @page_limit;

-- name: ListChannelsAfter :many
-- Keep the non-null tuple boundary separate from the legacy optional cursor so
-- generic prepared plans see a plain row comparison on (last_seen, id).
SELECT c.* FROM channels c
WHERE (c.last_seen, c.id) < (@cursor_ts::timestamptz, @cursor_id::integer)
  AND (@channel_hash::bytea IS NULL OR c.channel_hash = @channel_hash)
  AND (COALESCE(cardinality(@iatas::bpchar[]), 0) = 0
    OR EXISTS (SELECT 1 FROM meshmapper_channel_members m
      WHERE m.key_fingerprint = c.key_fingerprint AND m.iata::bpchar = ANY(@iatas::bpchar[]))
    OR EXISTS (SELECT 1 FROM channel_config_scopes s
      WHERE s.key_fingerprint = c.key_fingerprint AND (s.region_slug IS NULL OR s.region_slug IN (
        SELECT r.slug FROM regions r JOIN region_iatas ri ON ri.region_id = r.id
        WHERE ri.iata = ANY(@iatas::bpchar[])))))
  AND (sqlc.narg(key_known)::boolean IS NULL OR COALESCE(c.key_known, false) = sqlc.narg(key_known))
ORDER BY c.last_seen DESC, c.id DESC
LIMIT @page_limit;

-- name: GetChannelByID :one
SELECT * FROM channels WHERE id = $1;

-- ============================================================
-- CHANNEL MESSAGES
-- ============================================================

-- name: InsertChannelMessage :one
-- Read the immutable first-packet scope in the same statement as insertion.
-- A later reception's transport code must not give live and historical messages different tags.
-- message_count is a lifetime count, bumped only for a new message. A historical (backfilled)
-- message queues its observation hours for a re-roll in the same statement, so the two can't diverge.
WITH inserted AS (
  INSERT INTO channel_messages (channel_id, packet_hash, sender_name, content, sent_at)
  VALUES ($1, $2, $3, $4, $5)
  ON CONFLICT (packet_hash) DO NOTHING
  RETURNING id, packet_hash, channel_id
), bump AS (
  UPDATE channels c SET message_count = c.message_count + 1
  FROM inserted WHERE c.id = inserted.channel_id
), dirty AS (
  INSERT INTO analytics_dirty_hours (hour)
  SELECT DISTINCT date_trunc('hour', po.heard_at, 'UTC')
  FROM packet_observations po JOIN inserted i ON i.packet_hash = po.packet_hash
  WHERE $6::boolean
  ON CONFLICT (hour) DO UPDATE SET enqueued_at = now()
), seed AS (
  -- Every stored observation's site, in the same statement; a later observation adds its own site.
  INSERT INTO channel_message_iatas (message_id, iata, channel_id, scope_id)
  SELECT DISTINCT i.id, po.iata, i.channel_id, p.scope_id
  FROM inserted i
  JOIN packets p ON p.packet_hash = i.packet_hash
  JOIN packet_observations po ON po.packet_hash = i.packet_hash
  ON CONFLICT (message_id, iata) DO NOTHING
)
SELECT inserted.id, ts.name AS scope_name, p.transport_codes_present
FROM inserted
JOIN packets p ON p.packet_hash = inserted.packet_hash
LEFT JOIN transport_scopes ts ON ts.id = p.scope_id;

-- name: InsertChannelMessageUnseeded :one
-- The seeded insert's fallback: the same statement without the site seed. The read-model
-- reconcile adds the message's sites within one interval.
WITH inserted AS (
  INSERT INTO channel_messages (channel_id, packet_hash, sender_name, content, sent_at)
  VALUES ($1, $2, $3, $4, $5)
  ON CONFLICT (packet_hash) DO NOTHING
  RETURNING id, packet_hash, channel_id
), bump AS (
  UPDATE channels c SET message_count = c.message_count + 1
  FROM inserted WHERE c.id = inserted.channel_id
), dirty AS (
  INSERT INTO analytics_dirty_hours (hour)
  SELECT DISTINCT date_trunc('hour', po.heard_at, 'UTC')
  FROM packet_observations po JOIN inserted i ON i.packet_hash = po.packet_hash
  WHERE $6::boolean
  ON CONFLICT (hour) DO UPDATE SET enqueued_at = now()
)
SELECT inserted.id, ts.name AS scope_name, p.transport_codes_present
FROM inserted
JOIN packets p ON p.packet_hash = inserted.packet_hash
LEFT JOIN transport_scopes ts ON ts.id = p.scope_id;

-- name: ListChannelMessages :many
-- Returns messages for a channel identified by integer ID.
-- Pass a zero/null timestamp for since to return all messages up to limit.
-- Pass empty string for iata to skip IATA filtering.
-- Pass cursor=0 to start from the beginning.
SELECT DISTINCT ON (cm.id) cm.*, encode(cm.packet_hash, 'hex') as packet_hash_hex, c.channel_hash, ts.name AS scope_name, p.transport_codes_present,
p.observation_count AS observation_count
FROM channel_messages cm
JOIN channels c ON c.id = cm.channel_id
JOIN packet_observations po ON po.packet_hash = cm.packet_hash
JOIN packets p ON p.packet_hash = cm.packet_hash
LEFT JOIN transport_scopes ts ON ts.id = p.scope_id
WHERE cm.channel_id = $1
  AND ($2::timestamptz IS NULL OR cm.sent_at >= $2)
  AND (COALESCE(cardinality($3::bpchar[]), 0) = 0 OR po.iata = ANY($3::bpchar[]))
  AND ($4::text = '' OR ts.name = $4::text)
  AND ($5::bigint = 0 OR cm.id < $5::bigint)
ORDER BY cm.id DESC
LIMIT $6;

-- name: ListAllChannelMessages :many
-- The original all-channel message statement, before the channel read model: no page runs it
-- (planpolicy.VerificationOnly); tests compare message pages with it.
-- Returns all messages across all channels with optional time, IATA, scope and cursor filters.
-- Pass empty string for iata or scope to skip those filters.
-- Pass cursor=0 to start from the beginning.
SELECT DISTINCT ON (cm.id) cm.*, encode(cm.packet_hash, 'hex') as packet_hash_hex, c.channel_hash, ts.name AS scope_name, p.transport_codes_present,
p.observation_count AS observation_count
FROM channel_messages cm
JOIN channels c ON c.id = cm.channel_id
JOIN packet_observations po ON po.packet_hash = cm.packet_hash
JOIN packets p ON p.packet_hash = cm.packet_hash
LEFT JOIN transport_scopes ts ON ts.id = p.scope_id
WHERE ($1::timestamptz IS NULL OR cm.sent_at >= $1)
  AND (COALESCE(cardinality($2::bpchar[]), 0) = 0 OR po.iata = ANY($2::bpchar[]))
  AND ($3::text = '' OR ts.name = $3::text)
  AND ($4::bigint = 0 OR cm.id < $4::bigint)
ORDER BY cm.id DESC
LIMIT $5;

-- name: ListChannelMessagesByHash :many
-- Returns messages for all channels matching a hash byte.
-- May return messages from multiple channels if the hash collides across different keys.
-- Pass empty string for iata or scope to skip those filters.
-- Pass cursor=0 to start from the beginning.
SELECT DISTINCT ON (cm.id) cm.*, c.channel_hash, ts.name AS scope_name, p.transport_codes_present,
  p.observation_count AS observation_count
FROM channel_messages cm
JOIN channels c ON c.id = cm.channel_id
JOIN packet_observations po ON po.packet_hash = cm.packet_hash
JOIN packets p ON p.packet_hash = cm.packet_hash
LEFT JOIN transport_scopes ts ON ts.id = p.scope_id
WHERE c.channel_hash = $1
  AND ($2::timestamptz IS NULL OR cm.sent_at >= $2)
  AND (COALESCE(cardinality($3::bpchar[]), 0) = 0 OR po.iata = ANY($3::bpchar[]))
  AND ($4::text = '' OR ts.name = $4::text)
  AND ($5::bigint = 0 OR cm.id < $5::bigint)
ORDER BY cm.id DESC
LIMIT $6;

-- name: ListMessagesAfterID :many
-- Returns messages after the given message ID, ordered oldest first.
-- Used for WS reconnect backfill.
SELECT DISTINCT ON (cm.id) cm.*, encode(cm.packet_hash, 'hex') as packet_hash_hex, c.channel_hash, ts.name AS scope_name, p.transport_codes_present,
p.observation_count AS observation_count
FROM channel_messages cm
JOIN channels c ON c.id = cm.channel_id
JOIN packet_observations po ON po.packet_hash = cm.packet_hash
JOIN packets p ON p.packet_hash = cm.packet_hash
LEFT JOIN transport_scopes ts ON ts.id = p.scope_id
WHERE cm.id > $1
  AND (COALESCE(cardinality($2::bpchar[]), 0) = 0 OR po.iata = ANY($2::bpchar[]))
  AND ($3::text = '' OR ts.name = $3::text)
ORDER BY cm.id ASC
LIMIT $4;

-- ============================================================
-- STATS
-- ============================================================

-- name: GetHourlyStats :many
SELECT iata, hour, observation_count
FROM analytics_hourly_iata_observations
WHERE (COALESCE(cardinality(@iatas::bpchar[]), 0) = 0 OR iata = ANY(@iatas::bpchar[]))
  AND hour >= @since::timestamptz
ORDER BY iata, hour;

-- name: GetTopNodes :many
-- Nodes by ADVERT hearings since the given hour. Live names win over the rolled snapshot;
-- node_id is NULL once the node row is gone. iata is a representative one.
WITH ranked AS (
  SELECT origin_pubkey, SUM(observations)::bigint AS observation_count, MAX(last_heard) AS last_heard,
         MAX(iata) AS iata, MAX(name) AS name, MAX(node_type) AS node_type
  FROM analytics_hourly_advert_hearings
  WHERE hour >= @since::timestamptz
    AND (COALESCE(cardinality(@iatas::bpchar[]), 0) = 0 OR iata = ANY(@iatas::bpchar[]))
  GROUP BY origin_pubkey
  ORDER BY observation_count DESC, origin_pubkey
  LIMIT @row_limit
)
SELECT n.id AS node_id, encode(r.origin_pubkey, 'hex') AS public_key,
       COALESCE(n.name, r.name, '')::text AS name, COALESCE(n.node_type, r.node_type, 0)::smallint AS node_type,
       r.iata::bpchar AS iata, r.observation_count, r.last_heard::timestamptz AS last_heard
FROM ranked r
LEFT JOIN nodes n ON n.public_key = r.origin_pubkey
ORDER BY r.observation_count DESC, r.origin_pubkey;

-- name: GetTopNodesAll :many
-- GetTopNodes for every IATA: one pass over the hours since @since. The plan router lets it use parallel
-- workers (planpolicy.ParallelWorkers).
WITH ranked AS (
  SELECT origin_pubkey, SUM(observations)::bigint AS observation_count, MAX(last_heard) AS last_heard,
         MAX(iata) AS iata, MAX(name) AS name, MAX(node_type) AS node_type
  FROM analytics_hourly_advert_hearings
  WHERE hour >= @since::timestamptz
  GROUP BY origin_pubkey
  ORDER BY observation_count DESC, origin_pubkey
  LIMIT @row_limit
)
SELECT n.id AS node_id, encode(r.origin_pubkey, 'hex') AS public_key,
       COALESCE(n.name, r.name, '')::text AS name, COALESCE(n.node_type, r.node_type, 0)::smallint AS node_type,
       r.iata::bpchar AS iata, r.observation_count, r.last_heard::timestamptz AS last_heard
FROM ranked r
LEFT JOIN nodes n ON n.public_key = r.origin_pubkey
ORDER BY r.observation_count DESC, r.origin_pubkey;

-- name: GetTopNodesProbe :many
-- GetTopNodes for 1 to 32 distinct IATAs: one rollup probe per (hour, IATA). @since is a UTC hour. An empty
-- @iatas matches nothing (every IATA is GetTopNodesAll).
-- The hours walked stay inside the table's own [min(hour), max(hour)]; an empty table walks none
-- (a NULL start makes generate_series return no rows).
WITH src AS (
  SELECT a.origin_pubkey, a.observations, a.last_heard, a.iata, a.name, a.node_type
  FROM generate_series((SELECT CASE WHEN min(hour) IS NOT NULL THEN GREATEST(@since::timestamptz, min(hour)) END FROM analytics_hourly_advert_hearings),
                       (SELECT LEAST(date_trunc('hour', now(), 'UTC'), max(hour)) FROM analytics_hourly_advert_hearings), interval '1 hour') g(h)
  CROSS JOIN (SELECT DISTINCT unnest(@iatas::bpchar[]) AS iata) i
  CROSS JOIN LATERAL (SELECT x.origin_pubkey, x.observations, x.last_heard, x.iata, x.name, x.node_type
                      FROM analytics_hourly_advert_hearings x WHERE x.hour = g.h AND x.iata = i.iata OFFSET 0) a
), ranked AS (
  SELECT origin_pubkey, SUM(observations)::bigint AS observation_count, MAX(last_heard) AS last_heard,
         MAX(iata) AS iata, MAX(name) AS name, MAX(node_type) AS node_type
  FROM src
  GROUP BY origin_pubkey
  ORDER BY observation_count DESC, origin_pubkey
  LIMIT @row_limit
)
SELECT n.id AS node_id, encode(r.origin_pubkey, 'hex') AS public_key,
       COALESCE(n.name, r.name, '')::text AS name, COALESCE(n.node_type, r.node_type, 0)::smallint AS node_type,
       r.iata::bpchar AS iata, r.observation_count, r.last_heard::timestamptz AS last_heard
FROM ranked r
LEFT JOIN nodes n ON n.public_key = r.origin_pubkey
ORDER BY r.observation_count DESC, r.origin_pubkey;

-- name: GetStatsPayloadBreakdown :many
-- Payload-type observation counts for the hours in [@since, @until), from the hourly rollup.
SELECT
  payload_type,
  SUM(count)::bigint AS count
FROM analytics_hourly_payload_breakdown
WHERE (COALESCE(cardinality(@iatas::bpchar[]), 0) = 0 OR iata = ANY(@iatas::bpchar[]))
  AND hour >= @since::timestamptz AND hour < @until::timestamptz
GROUP BY payload_type
ORDER BY count DESC;

-- name: GetStatsNodeTypesAll :many
-- Unfiltered node counts by type; never reads node_iatas.
SELECT n.node_type, count(*)::bigint AS count
FROM nodes n
GROUP BY n.node_type
ORDER BY count DESC;

-- name: GetStatsNodeTypesByIATAs :many
-- Node counts by type for nodes heard in any of @iatas.
SELECT n.node_type, count(*)::bigint AS count
FROM nodes n
WHERE EXISTS (SELECT 1 FROM node_iatas ni WHERE ni.node_id = n.id AND ni.iata = ANY(@iatas::bpchar[]))
GROUP BY n.node_type
ORDER BY count DESC;

-- name: GetStatsTopObservers :many
-- Top N observers since the given hour. Counts sum across matched IATAs; iata is a
-- representative one. Live names win over the rolled snapshot.
WITH ranked AS (
  SELECT observer_id, SUM(observation_count)::bigint AS observation_count, MAX(iata) AS iata,
         MAX(display_name) AS display_name, MAX(observer_type) AS observer_type
  FROM analytics_hourly_observer_identity
  WHERE hour >= @since::timestamptz
    AND (COALESCE(cardinality(@iatas::bpchar[]), 0) = 0 OR iata = ANY(@iatas::bpchar[]))
  GROUP BY observer_id
  ORDER BY observation_count DESC, observer_id
  LIMIT @row_limit
)
SELECT r.observer_id AS id, COALESCE(o.display_name, r.display_name, '')::text AS display_name,
       COALESCE(o.observer_type, r.observer_type, '')::text AS observer_type,
       r.observation_count, r.iata::bpchar AS iata
FROM ranked r
LEFT JOIN observers o ON o.id = r.observer_id
ORDER BY r.observation_count DESC, r.observer_id;

-- name: GetStatsTopAdvertisers :many
-- Top N advertisers since the given hour, ranked by flood or direct adverts (@sort). Each ADVERT
-- packet counts once per hour heard, however many of the requested IATAs heard it. Live names win.
WITH ranked AS (
  SELECT origin_pubkey, SUM(advert_packets)::bigint AS advert_count,
         SUM(flood_packets)::bigint AS flood_advert_count, SUM(direct_packets)::bigint AS direct_advert_count
  FROM analytics_hourly_advert_sets
  WHERE hour >= @since::timestamptz
    AND (COALESCE(cardinality(@iatas::bpchar[]), 0) = 0 OR iatas && @iatas::bpchar[])
  GROUP BY origin_pubkey
  ORDER BY CASE WHEN @sort::text = 'flood' THEN SUM(flood_packets) ELSE SUM(direct_packets) END DESC,
           advert_count DESC, origin_pubkey
  LIMIT @row_limit
), heard AS (
  SELECT h.origin_pubkey, MAX(h.last_heard) AS last_heard, MAX(h.iata) AS iata,
         MAX(h.name) AS name, MAX(h.node_type) AS node_type
  FROM analytics_hourly_advert_hearings h
  WHERE h.hour >= @since::timestamptz AND h.origin_pubkey IN (SELECT origin_pubkey FROM ranked)
    AND (COALESCE(cardinality(@iatas::bpchar[]), 0) = 0 OR h.iata = ANY(@iatas::bpchar[]))
  GROUP BY h.origin_pubkey
)
SELECT n.id AS node_id, encode(r.origin_pubkey, 'hex') AS public_key,
       COALESCE(n.name, h.name, '')::text AS name, COALESCE(n.node_type, h.node_type, 0)::smallint AS node_type,
       r.advert_count, r.flood_advert_count, r.direct_advert_count,
       h.last_heard::timestamptz AS last_heard, COALESCE(h.iata, '')::bpchar AS iata
FROM ranked r
LEFT JOIN heard h ON h.origin_pubkey = r.origin_pubkey
LEFT JOIN nodes n ON n.public_key = r.origin_pubkey
ORDER BY CASE WHEN @sort::text = 'flood' THEN r.flood_advert_count ELSE r.direct_advert_count END DESC,
         r.advert_count DESC, r.origin_pubkey;

-- name: GetStatsTopAdvertisersProbe :many
-- GetStatsTopAdvertisers for at most 32 distinct IATAs: the hearings part probes per (hour, IATA),
-- walking only hours inside the hearings table's [min(hour), max(hour)].
WITH ranked AS (
  SELECT origin_pubkey, SUM(advert_packets)::bigint AS advert_count,
         SUM(flood_packets)::bigint AS flood_advert_count, SUM(direct_packets)::bigint AS direct_advert_count
  FROM analytics_hourly_advert_sets
  WHERE hour >= @since::timestamptz
    AND (COALESCE(cardinality(@iatas::bpchar[]), 0) = 0 OR iatas && @iatas::bpchar[])
  GROUP BY origin_pubkey
  ORDER BY CASE WHEN @sort::text = 'flood' THEN SUM(flood_packets) ELSE SUM(direct_packets) END DESC,
           advert_count DESC, origin_pubkey
  LIMIT @row_limit
), heard_rows AS (
  SELECT h.origin_pubkey, h.last_heard, h.iata, h.name, h.node_type
  FROM analytics_hourly_advert_hearings h
  WHERE h.hour >= @since::timestamptz AND COALESCE(cardinality(@iatas::bpchar[]), 0) = 0
    AND h.origin_pubkey IN (SELECT origin_pubkey FROM ranked)
  UNION ALL
  SELECT h.origin_pubkey, h.last_heard, h.iata, h.name, h.node_type
  FROM generate_series((SELECT CASE WHEN min(hour) IS NOT NULL THEN GREATEST(@since::timestamptz, min(hour)) END FROM analytics_hourly_advert_hearings),
                       (SELECT LEAST(date_trunc('hour', now(), 'UTC'), max(hour)) FROM analytics_hourly_advert_hearings), interval '1 hour') g(h)
  CROSS JOIN (SELECT DISTINCT unnest(@iatas::bpchar[]) AS iata) i
  CROSS JOIN LATERAL (SELECT x.origin_pubkey, x.last_heard, x.iata, x.name, x.node_type
                      FROM analytics_hourly_advert_hearings x WHERE x.hour = g.h AND x.iata = i.iata OFFSET 0) h
  WHERE cardinality(@iatas::bpchar[]) > 0 AND h.origin_pubkey IN (SELECT origin_pubkey FROM ranked)
), heard AS (
  SELECT origin_pubkey, MAX(last_heard) AS last_heard, MAX(iata) AS iata, MAX(name) AS name, MAX(node_type) AS node_type
  FROM heard_rows GROUP BY origin_pubkey
)
SELECT n.id AS node_id, encode(r.origin_pubkey, 'hex') AS public_key,
       COALESCE(n.name, h.name, '')::text AS name, COALESCE(n.node_type, h.node_type, 0)::smallint AS node_type,
       r.advert_count, r.flood_advert_count, r.direct_advert_count,
       h.last_heard::timestamptz AS last_heard, COALESCE(h.iata, '')::bpchar AS iata
FROM ranked r
LEFT JOIN heard h ON h.origin_pubkey = r.origin_pubkey
LEFT JOIN nodes n ON n.public_key = r.origin_pubkey
ORDER BY CASE WHEN @sort::text = 'flood' THEN r.flood_advert_count ELSE r.direct_advert_count END DESC,
         r.advert_count DESC, r.origin_pubkey;

-- name: GetStatsClockDrift :many
-- Repeaters/room servers (node_type 2/3) whose current advert-derived clock drift exceeds
-- the given threshold in magnitude, worst first. Not time-windowed -- reflects each node's
-- latest measured drift, not an aggregate over a period.
-- Select the filtered page before aggregating its IATA memberships.
WITH page AS (
SELECT
  n.id,
  n.name,
  n.node_type,
  n.device_clock_drift_seconds,
  n.last_advert_at
FROM nodes n
WHERE n.node_type IN (2, 3)
  AND n.device_clock_drift_seconds IS NOT NULL
  AND ABS(n.device_clock_drift_seconds) > $1::int
  AND (COALESCE(cardinality($2::bpchar[]), 0) = 0 OR n.id IN (SELECT node_id FROM node_iatas WHERE iata = ANY($2::bpchar[])))
ORDER BY ABS(n.device_clock_drift_seconds) DESC
LIMIT $3
)
SELECT n.id, n.name, n.node_type, n.device_clock_drift_seconds, n.last_advert_at,
  (SELECT json_agg(json_build_object('iata', ni.iata, 'lastHeard', (extract(epoch from ni.last_heard) * 1000)::bigint) ORDER BY ni.last_heard DESC)
   FROM node_iatas ni WHERE ni.node_id = n.id) AS iatas
FROM page n
ORDER BY ABS(n.device_clock_drift_seconds) DESC;

-- name: GetStatsTopTalkers :many
-- Top N senders since the given hour. Each message counts once per hour heard, however many
-- of the requested IATAs heard it (IATA-set rollup).
SELECT
  sender_name,
  SUM(messages)::bigint AS message_count,
  MAX(last_sent)::timestamptz AS last_sent
FROM analytics_hourly_talker_sets
WHERE hour >= @since::timestamptz
  AND (COALESCE(cardinality(@iatas::bpchar[]), 0) = 0 OR iatas && @iatas::bpchar[])
GROUP BY sender_name
ORDER BY message_count DESC, sender_name
LIMIT @row_limit;

-- name: GetRadioPresets :many
SELECT preset, iata, source_type, count
FROM mv_radio_presets
WHERE ($1::text = '' OR preset = $1::text)
  AND (COALESCE(cardinality($2::bpchar[]), 0) = 0 OR iata = ANY($2::bpchar[]))
ORDER BY preset, iata, source_type;

-- name: GetScopeStatsHourly :many
-- GetScopeStats packet counts split by hour (same window and IATA-set filter), with the
-- distinct observers and advertising nodes active in each scope that hour. Empty hours omitted.
WITH pk AS (
    SELECT s.scope_id, s.hour, SUM(s.packets)::bigint AS n
    FROM analytics_hourly_scope_sets s
    WHERE s.hour >= @since::timestamptz
      AND (COALESCE(cardinality(@iatas::bpchar[]), 0) = 0 OR s.iatas && @iatas::bpchar[])
    GROUP BY s.scope_id, s.hour
), ob AS (
    SELECT o.scope_id, o.hour, COUNT(DISTINCT o.observer_id)::bigint AS n
    FROM analytics_hourly_scope_observers o
    WHERE o.hour >= @since::timestamptz
      AND (COALESCE(cardinality(@iatas::bpchar[]), 0) = 0 OR o.iata = ANY(@iatas::bpchar[]))
    GROUP BY o.scope_id, o.hour
), nd AS (
    SELECT d.scope_id, d.hour, COUNT(DISTINCT d.origin_pubkey)::bigint AS n
    FROM analytics_hourly_scope_nodes d
    WHERE d.hour >= @since::timestamptz
      AND (COALESCE(cardinality(@iatas::bpchar[]), 0) = 0 OR d.iata = ANY(@iatas::bpchar[]))
    GROUP BY d.scope_id, d.hour
), k AS (
    SELECT scope_id, hour FROM pk UNION SELECT scope_id, hour FROM ob UNION SELECT scope_id, hour FROM nd
)
SELECT ts.name, k.hour,
       COALESCE(pk.n, 0)::bigint AS packets,
       COALESCE(ob.n, 0)::bigint AS observers,
       COALESCE(nd.n, 0)::bigint AS nodes
FROM k
JOIN transport_scopes ts ON ts.id = k.scope_id
LEFT JOIN pk ON pk.scope_id = k.scope_id AND pk.hour = k.hour
LEFT JOIN ob ON ob.scope_id = k.scope_id AND ob.hour = k.hour
LEFT JOIN nd ON nd.scope_id = k.scope_id AND nd.hour = k.hour
WHERE COALESCE(pk.n, 0) > 0 OR COALESCE(ob.n, 0) > 0 OR COALESCE(nd.n, 0) > 0
ORDER BY ts.name, k.hour;

-- name: GetScopeStats :many
-- Packets since the given hour come from the IATA-set rollup (counted once per hour heard).
-- Observer and node counts are current memberships; observers filter by their latest IATA.
WITH packet_counts AS (
    SELECT s.scope_id, SUM(s.packets)::bigint AS packet_count
    FROM analytics_hourly_scope_sets s
    WHERE s.hour >= @since::timestamptz
      AND (COALESCE(cardinality(@iatas::bpchar[]), 0) = 0 OR s.iatas && @iatas::bpchar[])
    GROUP BY s.scope_id
), observer_counts AS (
    SELECT os.scope_id, COUNT(*)::bigint AS observer_count
    FROM observer_scopes os JOIN observers o ON o.id = os.observer_id
    WHERE COALESCE(cardinality(@iatas::bpchar[]), 0) = 0 OR o.last_iata = ANY(@iatas::bpchar[])
    GROUP BY os.scope_id
), node_counts AS (
    SELECT n.default_scope_id AS scope_id, COUNT(*)::bigint AS node_count
    FROM nodes n
    WHERE n.default_scope_id IS NOT NULL
      AND (COALESCE(cardinality(@iatas::bpchar[]), 0) = 0
        OR n.id IN (SELECT node_id FROM node_iatas WHERE iata = ANY(@iatas::bpchar[])))
    GROUP BY n.default_scope_id
)
SELECT
    ts.name,
    COALESCE(pc.packet_count, 0)::bigint AS packet_count,
    COALESCE(oc.observer_count, 0)::bigint AS observer_count,
    COALESCE(nc.node_count, 0)::bigint AS node_count
FROM transport_scopes ts
LEFT JOIN packet_counts pc ON pc.scope_id = ts.id
LEFT JOIN observer_counts oc ON oc.scope_id = ts.id
LEFT JOIN node_counts nc ON nc.scope_id = ts.id
ORDER BY ts.name;

-- ============================================================
-- REGIONS
-- ============================================================

-- name: ListRegions :many
-- Each region with its detail and member IATAs, so clients resolve every region in one call.
SELECT r.id, r.slug, r.name, r.description, r.center_lat, r.center_lng, r.zoom_level,
       COALESCE((SELECT array_agg(ri.iata::text ORDER BY ri.iata) FROM region_iatas ri WHERE ri.region_id = r.id),
                '{}')::text[] AS iatas
FROM regions r
ORDER BY r.display_order, r.name;

-- name: GetRegion :one
SELECT id, slug, name, description, center_lat, center_lng, zoom_level
FROM regions
WHERE id = $1;

-- name: GetRegionBySlug :one
SELECT id, slug, name, description, center_lat, center_lng, zoom_level
FROM regions
WHERE slug = $1;

-- name: GetRegionIATAs :many
SELECT iata FROM region_iatas
WHERE region_id = $1
ORDER BY iata;

-- name: UpsertRegion :one
INSERT INTO regions (slug, name, description, display_order, center_lat, center_lng, zoom_level, updated_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, NOW())
ON CONFLICT (slug) DO UPDATE SET
    name          = EXCLUDED.name,
    description   = EXCLUDED.description,
    display_order = EXCLUDED.display_order,
    center_lat    = EXCLUDED.center_lat,
    center_lng    = EXCLUDED.center_lng,
    zoom_level    = EXCLUDED.zoom_level,
    imported      = FALSE, -- config owns the slug from now on
    updated_at    = NOW()
RETURNING id;

-- name: DeleteRegionIATAsNotIn :exec
DELETE FROM region_iatas WHERE region_id = @region_id AND NOT (iata = ANY(@keep::bpchar[]));

-- name: AddRegionIATAs :exec
INSERT INTO region_iatas (region_id, iata)
SELECT @region_id, unnest(@iatas::bpchar[])
ON CONFLICT (region_id, iata) DO NOTHING;

-- name: ListRegionState :many
-- Every region with its members, for reconciling imported MeshMapper groups.
SELECT r.slug, r.name, COALESCE(r.display_order, 0)::int AS display_order, r.imported, r.center_lat, r.center_lng,
    COALESCE(array_agg(ri.iata::text ORDER BY ri.iata) FILTER (WHERE ri.iata IS NOT NULL), '{}')::text[] AS iatas
FROM regions r
LEFT JOIN region_iatas ri ON ri.region_id = r.id
GROUP BY r.id
ORDER BY r.slug;

-- name: UpsertImportedRegion :one
-- A hand-written region owns its slug: the WHERE turns a clash into no row.
INSERT INTO regions (slug, name, display_order, center_lat, center_lng, zoom_level, imported, updated_at)
VALUES (@slug, @name, @display_order, sqlc.narg(center_lat), sqlc.narg(center_lng), NULL, TRUE, NOW())
ON CONFLICT (slug) DO UPDATE SET
    name          = EXCLUDED.name,
    display_order = EXCLUDED.display_order,
    center_lat    = EXCLUDED.center_lat,
    center_lng    = EXCLUDED.center_lng,
    updated_at    = NOW()
WHERE regions.imported
RETURNING id;

-- name: PruneImportedRegions :many
DELETE FROM regions WHERE imported AND NOT (slug = ANY(@keep::text[])) RETURNING slug;

-- ============================================================
-- TRACES
-- ============================================================

-- name: ListTraceTags :many
-- Tags, most recent first. Filters match the tag summary (see RecordTrace).
SELECT
    encode(t.trace_tag, 'hex') AS trace_tag,
    t.first_heard_at,
    t.last_heard_at,
    t.packet_count,
    (SELECT COUNT(*)
     FROM trace_iatas ti
     WHERE ti.trace_tag = t.trace_tag
       AND (COALESCE(cardinality($1::bpchar[]), 0) = 0 OR ti.iata = ANY($1::bpchar[]))) AS iata_count,
    COALESCE(t.trace_type, '')::text AS trace_type,
    t.best_payload
FROM trace_tags t
WHERE (COALESCE(cardinality($1::bpchar[]), 0) = 0 OR EXISTS (
        SELECT 1 FROM trace_iatas ti WHERE ti.trace_tag = t.trace_tag AND ti.iata = ANY($1::bpchar[])))
  AND ($2::text = '' OR t.scope_id = (SELECT id FROM transport_scopes WHERE name = $2))
  AND ($3::timestamptz IS NULL OR t.first_heard_at >= $3)
  AND ($4::timestamptz IS NULL OR t.first_heard_at <= $4)
  -- Keyset on the millisecond clients see, tie-broken by tag; matches idx_trace_tags_keyset.
  -- A NULL cursor starts at ('infinity', ''), which is above every row only while last_heard_at is finite: UpsertPacket
  -- writes NOW() and RecordTrace a finite heard time.
  AND (date_trunc('milliseconds', t.last_heard_at, 'UTC'), t.trace_tag)
      < (COALESCE($5::timestamptz, 'infinity'::timestamptz), COALESCE($8::bytea, ''::bytea))
  AND ($7::text = '' OR t.trace_type = $7)
ORDER BY date_trunc('milliseconds', t.last_heard_at, 'UTC') DESC, t.trace_tag DESC
LIMIT $6;

-- ============================================================
-- ROUTES
-- ============================================================

-- name: UpsertKnownRoute :exec
-- Route identity is path_key, an md5 of node_ids computed by the caller.
-- On conflict, observation_count and last_seen are bumped and hash_prefix follows the
-- latest hearing, so evidence matches the hash width the route uses now.
INSERT INTO known_routes (path_key, node_ids, hash_prefix, iata, hop_count)
VALUES ($1, $2, $3, $4, $5)
ON CONFLICT (iata, path_key) DO UPDATE SET
  hash_prefix = EXCLUDED.hash_prefix,
  last_seen = NOW(),
  observation_count = known_routes.observation_count + 1;

-- name: ListKnownRoutesByIATA :many
-- iata as a range keeps it in the pathkeys, so only idx_known_routes_iata_keyset returns rows in
-- order; with = a generic plan may walk the global keyset. No cursor: NULL ts and id 0.
SELECT id, node_ids, hash_prefix, iata, hop_count, first_seen, last_seen, observation_count
FROM known_routes
WHERE iata >= @iata::bpchar AND iata <= @iata::bpchar
  AND (date_trunc('milliseconds', last_seen, 'UTC'), id)
        < (COALESCE(sqlc.narg('cursor_ts')::timestamptz, 'infinity'::timestamptz), @cursor_id::bigint)
ORDER BY iata, date_trunc('milliseconds', last_seen, 'UTC') DESC, id DESC
LIMIT @page_limit;

-- name: ListKnownRoutesByIATAHop :many
-- Custom plans only (class C: PlanRouter runs it unnamed): a generic plan walks the whole region for a rare hop.
-- The = form prices the Sort correctly; the range form under-costs it when a hop index exists.
SELECT id, node_ids, hash_prefix, iata, hop_count, first_seen, last_seen, observation_count
FROM known_routes
WHERE iata = @iata::bpchar
  AND hop_count = @hop_count
  AND (date_trunc('milliseconds', last_seen, 'UTC'), id)
        < (COALESCE(sqlc.narg('cursor_ts')::timestamptz, 'infinity'::timestamptz), @cursor_id::bigint)
ORDER BY date_trunc('milliseconds', last_seen, 'UTC') DESC, id DESC
LIMIT @page_limit;

-- name: ListKnownRoutesByIATAs :many
-- Several IATAs' page: each IATA's own page from idx_known_routes_iata_keyset, merged. A list costs at most its
-- length times the page however sparse its IATAs are, where filtering the global keyset walks past every other IATA.
SELECT r.id, r.node_ids, r.hash_prefix, r.iata, r.hop_count, r.first_seen, r.last_seen, r.observation_count
FROM (SELECT DISTINCT unnest(@iatas::bpchar[]) AS iata) i
CROSS JOIN LATERAL (
  SELECT kr.id, kr.node_ids, kr.hash_prefix, kr.iata, kr.hop_count, kr.first_seen, kr.last_seen, kr.observation_count
  FROM known_routes kr
  WHERE kr.iata = i.iata
    AND (date_trunc('milliseconds', kr.last_seen, 'UTC'), kr.id)
          < (COALESCE(sqlc.narg('cursor_ts')::timestamptz, 'infinity'::timestamptz), @cursor_id::bigint)
  ORDER BY date_trunc('milliseconds', kr.last_seen, 'UTC') DESC, kr.id DESC
  LIMIT @page_limit
) r
ORDER BY date_trunc('milliseconds', r.last_seen, 'UTC') DESC, r.id DESC
LIMIT @page_limit;

-- name: ListKnownRoutesByIATAsHop :many
-- ListKnownRoutesByIATAs with a hop filter; each IATA's page is ListKnownRoutesByIATAHop's.
SELECT r.id, r.node_ids, r.hash_prefix, r.iata, r.hop_count, r.first_seen, r.last_seen, r.observation_count
FROM (SELECT DISTINCT unnest(@iatas::bpchar[]) AS iata) i
CROSS JOIN LATERAL (
  SELECT kr.id, kr.node_ids, kr.hash_prefix, kr.iata, kr.hop_count, kr.first_seen, kr.last_seen, kr.observation_count
  FROM known_routes kr
  WHERE kr.iata = i.iata
    AND kr.hop_count = @hop_count
    AND (date_trunc('milliseconds', kr.last_seen, 'UTC'), kr.id)
          < (COALESCE(sqlc.narg('cursor_ts')::timestamptz, 'infinity'::timestamptz), @cursor_id::bigint)
  ORDER BY date_trunc('milliseconds', kr.last_seen, 'UTC') DESC, kr.id DESC
  LIMIT @page_limit
) r
ORDER BY date_trunc('milliseconds', r.last_seen, 'UTC') DESC, r.id DESC
LIMIT @page_limit;

-- name: ListKnownRoutesGlobal :many
SELECT id, node_ids, hash_prefix, iata, hop_count, first_seen, last_seen, observation_count
FROM known_routes
WHERE (date_trunc('milliseconds', last_seen, 'UTC'), id)
        < (COALESCE(sqlc.narg('cursor_ts')::timestamptz, 'infinity'::timestamptz), @cursor_id::bigint)
ORDER BY date_trunc('milliseconds', last_seen, 'UTC') DESC, id DESC
LIMIT @page_limit;

-- name: GetKnownRoutesHopStats :one
-- The statistics the planner holds for known_routes.hop_count, read so the store can tell a small hop group from a
-- large one (see ListKnownRoutesGlobalHop). The columns are NULL before the table is first analyzed.
SELECT c.reltuples::float8 AS reltuples, (s.attname IS NOT NULL)::bool AS has_stats,
       s.most_common_vals::text::int[] AS hop_values, s.most_common_freqs::float8[] AS hop_freqs,
       COALESCE(s.null_frac, 0)::float8 AS null_frac, COALESCE(s.n_distinct, 0)::float8 AS n_distinct
FROM pg_catalog.pg_class c
JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
LEFT JOIN pg_catalog.pg_stats s
  ON s.schemaname = n.nspname AND s.tablename = c.relname AND s.attname = 'hop_count' AND NOT s.inherited
WHERE c.oid = 'known_routes'::regclass;

-- name: ListKnownRoutesGlobalHop :many
-- Custom plans only (class C: PlanRouter runs it unnamed), so the planner drops the branch @read_group turns off.
-- The planner's own break-even between reading the whole hop group from the hop index and walking the keyset index
-- sits far below the real one, so a mid-size group could flip, by ANALYZE sample, to a walk ten times dearer. The
-- store sets @read_group for a group whose estimate is under the real break-even (see hopGroupIsSmall): that branch
-- (kh) reads the group and sorts it. Otherwise today's statement runs (kk). Each branch returns rows in keyset order.
SELECT h.id, h.node_ids, h.hash_prefix, h.iata, h.hop_count, h.first_seen, h.last_seen, h.observation_count
FROM (
  (SELECT r.id, r.node_ids, r.hash_prefix, r.iata, r.hop_count, r.first_seen, r.last_seen, r.observation_count
   FROM (SELECT kh.id, kh.node_ids, kh.hash_prefix, kh.iata, kh.hop_count, kh.first_seen, kh.last_seen, kh.observation_count
         FROM known_routes kh
         WHERE kh.hop_count = @hop_count
           AND (date_trunc('milliseconds', kh.last_seen, 'UTC'), kh.id)
                 < (COALESCE(sqlc.narg('cursor_ts')::timestamptz, 'infinity'::timestamptz), @cursor_id::bigint)
           AND @read_group::bool
         OFFSET 0) r
   ORDER BY date_trunc('milliseconds', r.last_seen, 'UTC') DESC, r.id DESC
   LIMIT @page_limit)
  UNION ALL
  (SELECT kk.id, kk.node_ids, kk.hash_prefix, kk.iata, kk.hop_count, kk.first_seen, kk.last_seen, kk.observation_count
   FROM known_routes kk
   WHERE kk.hop_count = @hop_count
     AND (date_trunc('milliseconds', kk.last_seen, 'UTC'), kk.id)
           < (COALESCE(sqlc.narg('cursor_ts')::timestamptz, 'infinity'::timestamptz), @cursor_id::bigint)
     AND NOT @read_group::bool
   ORDER BY date_trunc('milliseconds', kk.last_seen, 'UTC') DESC, kk.id DESC
   LIMIT @page_limit)
) h
ORDER BY date_trunc('milliseconds', h.last_seen, 'UTC') DESC, h.id DESC
LIMIT @page_limit;

-- name: GetKnownRoutesByNodes :many
-- Routes containing @nodes[i] in IATA @iatas[i] (aligned, one node per IATA). The &&
-- drives the node_ids GIN index; the indexed check keeps LIMIT counting real matches.
-- hop_count + 0: no hop_count-led index may supply this order (a LIMIT walk would check the GIN conditions row by row).
SELECT id, node_ids, hash_prefix, iata, hop_count, first_seen, last_seen, observation_count
FROM known_routes kr
WHERE kr.node_ids && @nodes::uuid[]
  AND kr.iata = ANY(@iatas::bpchar[])
  AND (@nodes::uuid[])[array_position(@iatas::bpchar[], kr.iata)] = ANY(kr.node_ids)
ORDER BY hop_count + 0 ASC, last_seen DESC
LIMIT @row_limit;

-- name: SearchKnownRoutesByNodes :many
-- Routes holding a source and a destination candidate; callers check order and IATA.
-- A route's hops resolve in its own IATA, so candidates from other IATAs can't match.
-- Both && predicates use the node_ids GIN index.
-- hop_count + 0: no hop_count-led index may supply this order (a LIMIT walk would check the GIN conditions row by row).
SELECT id, node_ids, hash_prefix, iata, hop_count, first_seen, last_seen, observation_count
FROM known_routes kr
WHERE kr.node_ids && @from_nodes::uuid[]
  AND kr.node_ids && @to_nodes::uuid[]
  AND kr.iata = ANY(@iatas::bpchar[])
ORDER BY hop_count + 0 ASC, last_seen DESC
LIMIT @row_limit;

-- ============================================================
-- NEIGHBORS
-- ============================================================

-- name: UpsertNodeNeighbor :exec
-- Records or updates a neighbor relationship between two nodes observed in the same IATA.
-- node_id is the advertising node, neighbor_id is the first-hop forwarder.
-- snr is optional; pass NULL when no signal reading is available (the
-- common case). regionScope is optional too; pass NULL whenever the OTA
-- scope query for this neighbor didn't succeed (status != "responded"),
-- so a failed/timed-out query doesn't erase a previously known scope.
-- On conflict, snr and region_scope are only overwritten when a new
-- non-null value is supplied.
INSERT INTO node_neighbors (node_id, neighbor_id, iata, observation_count, snr, region_scope)
VALUES ($1, $2, $3, 1, $4, $5)
ON CONFLICT (node_id, neighbor_id, iata) DO UPDATE SET
  last_seen         = NOW(),
  observation_count = node_neighbors.observation_count + 1,
  snr               = COALESCE(EXCLUDED.snr, node_neighbors.snr),
  region_scope      = COALESCE(EXCLUDED.region_scope, node_neighbors.region_scope);

-- name: UpdateObserverRegionScope :exec
-- Records the observer's own OTA-reported region scope, from the "self"
-- field of a /neighbors report. Always known (not queried OTA), so this
-- unconditionally overwrites, unlike the neighbor-side region_scope.
UPDATE observers SET region_scope = $2 WHERE id = $1;

-- name: GetNodeNeighbors :many
-- Returns the neighbors of a node with details, ordered by most recently seen.
SELECT
    n.id, n.public_key, n.name, n.node_type, n.latitude, n.longitude,
    nn.iata, nn.observation_count, nn.first_seen, nn.last_seen, nn.snr
FROM node_neighbors nn
JOIN nodes n ON n.id = nn.neighbor_id
WHERE nn.node_id = $1
ORDER BY nn.last_seen DESC;

-- name: GetNeighborLinks :many
-- Neighbor rows between @a_nodes and @b_nodes in either orientation: ingest writes
-- adverts as (sender, forwarder) but traces as (receiver, sender). Callers normalise.
SELECT node_id, neighbor_id, last_seen
FROM node_neighbors
WHERE (node_id = ANY(@a_nodes::uuid[]) AND neighbor_id = ANY(@b_nodes::uuid[]))
   OR (node_id = ANY(@b_nodes::uuid[]) AND neighbor_id = ANY(@a_nodes::uuid[]));

-- ============================================================
-- HELPERS
-- ============================================================

-- Path hash resolution is split per prefix width so each query gets a
-- cacheable generic plan on its (iata, prefix_N) index; a single CASE
-- predicate forced a fresh custom plan on every call.

-- name: ResolvePathHashesP1 :many
SELECT ns.prefix_4 AS hash, n.id AS node_id, n.name, n.latitude, n.longitude, n.public_key
FROM node_short_ids ns
JOIN nodes n ON n.id = ns.node_id
WHERE ns.iata = $1
  AND n.node_type IN (2, 3)
  AND ns.prefix_1 = ANY($2::bytea[]);

-- name: ResolveEndpointHashes :many
-- Logical endpoints can be any advertised role, unlike intermediate relay hops.
-- Endpoint hashes are always one byte; use the existing (iata, prefix_1) index.
-- LIMIT 1 keeps generic plans on a node PK lookup per candidate instead of
-- flattening the join into a scan of all nodes. The PK already guarantees one row.
SELECT ns.prefix_1 AS hash, n.id AS node_id, n.name, n.latitude, n.longitude, n.public_key
FROM node_short_ids ns
CROSS JOIN LATERAL (
  SELECT id, name, latitude, longitude, public_key
  FROM nodes WHERE id = ns.node_id
  LIMIT 1
) n
WHERE ns.iata = $1
  AND ns.prefix_1 = ANY($2::bytea[]);

-- name: ResolveEndpointHashPairs :many
-- Batch form of ResolveEndpointHashes for a page of packets. Matches the cross
-- product of IATAs and hashes; callers pick out the pairs they asked for.
SELECT ns.iata, ns.prefix_1 AS hash, n.id AS node_id, n.name, n.latitude, n.longitude, n.public_key
FROM node_short_ids ns
CROSS JOIN LATERAL (
  SELECT id, name, latitude, longitude, public_key
  FROM nodes WHERE id = ns.node_id
  LIMIT 1
) n
WHERE ns.iata = ANY(@iatas::bpchar[])
  AND ns.prefix_1 = ANY(@hashes::bytea[]);

-- name: ResolvePathHashesP2 :many
SELECT ns.prefix_4 AS hash, n.id AS node_id, n.name, n.latitude, n.longitude, n.public_key
FROM node_short_ids ns
JOIN nodes n ON n.id = ns.node_id
WHERE ns.iata = $1
  AND n.node_type IN (2, 3)
  AND ns.prefix_2 = ANY($2::bytea[]);

-- name: ResolvePathHashesP3 :many
SELECT ns.prefix_4 AS hash, n.id AS node_id, n.name, n.latitude, n.longitude, n.public_key
FROM node_short_ids ns
JOIN nodes n ON n.id = ns.node_id
WHERE ns.iata = $1
  AND n.node_type IN (2, 3)
  AND ns.prefix_3 = ANY($2::bytea[]);

-- name: ResolvePathHashesP4 :many
SELECT ns.prefix_4 AS hash, n.id AS node_id, n.name, n.latitude, n.longitude, n.public_key
FROM node_short_ids ns
JOIN nodes n ON n.id = ns.node_id
WHERE ns.iata = $1
  AND n.node_type IN (2, 3)
  AND ns.prefix_4 = ANY($2::bytea[]);

-- name: ResolveRelayHashPairsP1 :many
-- Batch form of ResolvePathHashesP1 across IATAs; callers check uniqueness per IATA.
SELECT ns.iata, ns.prefix_4 AS hash, ns.node_id
FROM node_short_ids ns
JOIN nodes n ON n.id = ns.node_id
WHERE ns.iata = ANY(@iatas::bpchar[])
  AND n.node_type IN (2, 3)
  AND ns.prefix_1 = ANY(@hashes::bytea[]);

-- name: ResolveRelayHashPairsP2 :many
-- Batch form of ResolvePathHashesP2 across IATAs; callers check uniqueness per IATA.
SELECT ns.iata, ns.prefix_4 AS hash, ns.node_id
FROM node_short_ids ns
JOIN nodes n ON n.id = ns.node_id
WHERE ns.iata = ANY(@iatas::bpchar[])
  AND n.node_type IN (2, 3)
  AND ns.prefix_2 = ANY(@hashes::bytea[]);

-- name: ResolveRelayHashPairsP3 :many
-- Batch form of ResolvePathHashesP3 across IATAs; callers check uniqueness per IATA.
SELECT ns.iata, ns.prefix_4 AS hash, ns.node_id
FROM node_short_ids ns
JOIN nodes n ON n.id = ns.node_id
WHERE ns.iata = ANY(@iatas::bpchar[])
  AND n.node_type IN (2, 3)
  AND ns.prefix_3 = ANY(@hashes::bytea[]);

-- name: ResolveRelayHashPairsP4 :many
-- Batch form of ResolvePathHashesP4 across IATAs; callers check uniqueness per IATA.
SELECT ns.iata, ns.prefix_4 AS hash, ns.node_id
FROM node_short_ids ns
JOIN nodes n ON n.id = ns.node_id
WHERE ns.iata = ANY(@iatas::bpchar[])
  AND n.node_type IN (2, 3)
  AND ns.prefix_4 = ANY(@hashes::bytea[]);

-- name: RefreshRadioPresets :exec
REFRESH MATERIALIZED VIEW CONCURRENTLY mv_radio_presets;

-- name: FillReconfirmAmb :exec
-- Hop prefixes that match >1 node in an IATA, per width, into the sweep's temp table.
INSERT INTO reconfirm_amb (iata, len, prefix)
SELECT iata::text AS iata, 1::int AS len, prefix_1 AS prefix FROM node_short_ids GROUP BY iata, prefix_1 HAVING COUNT(*) > 1
UNION ALL
SELECT iata::text, 2::int, prefix_2 FROM node_short_ids GROUP BY iata, prefix_2 HAVING COUNT(*) > 1
UNION ALL
SELECT iata::text, 3::int, prefix_3 FROM node_short_ids GROUP BY iata, prefix_3 HAVING COUNT(*) > 1
UNION ALL
SELECT iata::text, 4::int, prefix_4 FROM node_short_ids GROUP BY iata, prefix_4 HAVING COUNT(*) > 1;

-- name: ReconfirmRoutesBatch :one
-- The next batch_size routes after the cursor in pkey order: deletes those with a departed hop
-- node or a hop prefix matching >1 node in that IATA (length-aware, reconfirm_amb). Writes no stamp.
-- The DELETE re-checks the newest row version. An empty last_iata means the walk passed the end.
WITH batch AS MATERIALIZED (
  SELECT r.iata, r.path_key, r.node_ids, r.hash_prefix FROM known_routes r
  WHERE (r.iata, r.path_key) > (@after_iata::bpchar, @after_key::bytea)
  ORDER BY r.iata, r.path_key
  LIMIT @batch_size),
dead AS (
  SELECT b.iata, b.path_key FROM batch b
  WHERE EXISTS (SELECT 1 FROM unnest(b.node_ids) AS hop(node_id)
                WHERE NOT EXISTS (SELECT 1 FROM node_short_ids ns WHERE ns.node_id = hop.node_id AND ns.iata = b.iata))
     OR EXISTS (SELECT 1 FROM unnest(b.hash_prefix) AS hp
                JOIN reconfirm_amb a ON a.iata = b.iata::text AND a.len = length(hp) AND a.prefix = hp)),
deleted AS (
  DELETE FROM known_routes kr USING dead d
  WHERE kr.iata = d.iata AND kr.path_key = d.path_key
    AND (EXISTS (SELECT 1 FROM unnest(kr.node_ids) AS hop(node_id)
                 WHERE NOT EXISTS (SELECT 1 FROM node_short_ids ns WHERE ns.node_id = hop.node_id AND ns.iata = kr.iata))
      OR EXISTS (SELECT 1 FROM unnest(kr.hash_prefix) AS hp
                 JOIN reconfirm_amb a ON a.iata = kr.iata::text AND a.len = length(hp) AND a.prefix = hp))
  RETURNING 1)
SELECT (SELECT count(*) FROM batch) AS scanned,
       (SELECT count(*) FROM deleted) AS deleted,
       coalesce((SELECT iata FROM batch ORDER BY iata DESC, path_key DESC LIMIT 1)::text, '')::text AS last_iata,
       coalesce((SELECT path_key FROM batch ORDER BY iata DESC, path_key DESC LIMIT 1), ''::bytea)::bytea AS last_key;

-- name: ReconfirmSliceEnd :one
-- Count the bounded slice and return its last key. A short slice ends the cycle.
SELECT slice.iata, slice.path_key, (count(*) OVER ())::bigint AS skipped
FROM (
    SELECT r.iata, r.path_key FROM known_routes r
    WHERE (r.iata, r.path_key) > (@after_iata::bpchar, @after_key::bytea)
    ORDER BY r.iata, r.path_key
    LIMIT @batch_size::int
) AS slice
ORDER BY slice.iata DESC, slice.path_key DESC LIMIT 1;

-- name: ReconfirmNeighbors :exec
-- Delete node_neighbors where the neighbor has departed from node_short_ids
-- for that IATA, or where its prefix_4 is now ambiguous.
-- Check each distinct regional neighbor once. Keep the one-row lookup correlated:
-- a flattened anti-join can rescan the whole identity catalogue for each edge.
WITH invalid AS MATERIALIZED (
    SELECT e.iata, e.neighbor_id
    FROM (SELECT DISTINCT iata, neighbor_id FROM node_neighbors) e
    LEFT JOIN LATERAL (
        SELECT s.node_id FROM node_short_ids s
        WHERE s.iata = e.iata AND s.node_id = e.neighbor_id
          AND NOT EXISTS (
              SELECT 1 FROM node_short_ids peer
              WHERE peer.iata = s.iata AND peer.prefix_4 = s.prefix_4
                AND peer.node_id <> s.node_id
          )
        LIMIT 1
    ) valid ON true
    WHERE valid.node_id IS NULL
)
DELETE FROM node_neighbors nn USING invalid
WHERE nn.iata = invalid.iata AND nn.neighbor_id = invalid.neighbor_id;

-- name: CreateAccount :one
INSERT INTO accounts (name) VALUES (sqlc.arg(name))
ON CONFLICT (name) WHERE deactivated_at IS NULL DO NOTHING
RETURNING id, name, created_at, deactivated_at;

-- name: ListAccounts :many
SELECT id, name, created_at, deactivated_at FROM accounts
ORDER BY created_at DESC, id DESC;

-- name: GetAccount :one
SELECT id, name, created_at, deactivated_at FROM accounts WHERE id = $1;

-- name: DeactivateAccount :one
-- Lock the current row before deciding the outcome, including when another
-- deactivation commits while this statement is waiting for its row lock.
WITH target AS MATERIALIZED (
    SELECT a.id, a.deactivated_at FROM accounts a WHERE a.id = $1 FOR UPDATE
), changed AS (
    UPDATE accounts a SET deactivated_at = NOW()
    FROM target t WHERE a.id = t.id AND t.deactivated_at IS NULL
    RETURNING a.id
)
SELECT EXISTS(SELECT 1 FROM target) AS found,
       EXISTS(SELECT 1 FROM changed) AS deactivated;

-- name: GetObserverActivityLiveSummary :one
-- Two indexed ranges, bounded to one observer; no legacy presence counters.
WITH latest AS (
 SELECT heard_at FROM packet_observations
 WHERE observer_id = @observer_id::uuid AND heard_at <= @generated_at::timestamptz
 ORDER BY heard_at DESC LIMIT 1
), hourly AS (
 SELECT COUNT(*)::bigint AS n FROM packet_observations
 WHERE observer_id = @observer_id::uuid
 AND heard_at >= @hour_start::timestamptz AND heard_at < @hour_end::timestamptz
)
SELECT (SELECT heard_at FROM latest)::timestamptz AS latest_recorded_at,
 hourly.n AS last_complete_hour FROM hourly;

-- name: GetScopeCatalogue :one
SELECT * FROM meshmapper_scope_catalogues WHERE iata = $1 AND url = $2;

-- name: ListScopeCatalogues :many
SELECT * FROM meshmapper_scope_catalogues ORDER BY iata, attempted_at;

-- name: SaveScopeCatalogue :exec
-- One statement commits the validated snapshot and its lookup identities together.
-- Empty arrays insert nothing. NULL payload/checked_at retain last-known-good data
-- after an error or 304. Imported names never replace existing manual metadata.
WITH inserted AS (
    INSERT INTO transport_scopes (name, transport_key, key_fingerprint, imported_only)
    SELECT entry.name, entry.key, entry.fingerprint, TRUE
    FROM (SELECT unnest(@names::text[]) AS name, unnest(@keys::bytea[]) AS key,
                 unnest(@fingerprints::bytea[]) AS fingerprint) AS entry
    ON CONFLICT (name) DO NOTHING
)
INSERT INTO meshmapper_scope_catalogues (iata, url, payload, etag, checked_at, attempted_at, next_attempt, last_error)
VALUES (@iata, @url, sqlc.narg(payload)::jsonb, sqlc.narg(etag)::text,
    sqlc.narg(checked_at)::timestamptz, @attempted_at, @next_attempt, @last_error)
ON CONFLICT (iata, url) DO UPDATE SET
    payload = COALESCE(EXCLUDED.payload, meshmapper_scope_catalogues.payload),
    etag = COALESCE(EXCLUDED.etag, meshmapper_scope_catalogues.etag),
    checked_at = COALESCE(EXCLUDED.checked_at, meshmapper_scope_catalogues.checked_at),
    attempted_at = EXCLUDED.attempted_at,
    next_attempt = EXCLUDED.next_attempt,
    last_error = EXCLUDED.last_error;

-- name: ListChannelCatalogues :many
SELECT * FROM meshmapper_channel_catalogues ORDER BY iata, attempted_at;

-- name: SaveChannelCatalogue :exec
-- NULL payload/etag/checked_at retain the last good list after an error or 304.
INSERT INTO meshmapper_channel_catalogues (iata, url, payload, etag, checked_at, attempted_at, next_attempt, last_error)
VALUES (@iata, @url, sqlc.narg(payload)::jsonb, sqlc.narg(etag)::text,
    sqlc.narg(checked_at)::timestamptz, @attempted_at, @next_attempt, @last_error)
ON CONFLICT (iata, url) DO UPDATE SET
    payload = COALESCE(EXCLUDED.payload, meshmapper_channel_catalogues.payload),
    etag = COALESCE(EXCLUDED.etag, meshmapper_channel_catalogues.etag),
    checked_at = COALESCE(EXCLUDED.checked_at, meshmapper_channel_catalogues.checked_at),
    attempted_at = EXCLUDED.attempted_at,
    next_attempt = EXCLUDED.next_attempt,
    last_error = EXCLUDED.last_error;

-- name: DeleteChannelMembersNotIn :exec
DELETE FROM meshmapper_channel_members WHERE iata = @iata AND NOT (key_fingerprint = ANY(@keep::bytea[]));

-- name: AddChannelMembers :exec
INSERT INTO meshmapper_channel_members (iata, key_fingerprint)
SELECT @iata, unnest(@fingerprints::bytea[])
ON CONFLICT (iata, key_fingerprint) DO NOTHING;

-- name: DeleteAllChannelMembers :exec
DELETE FROM meshmapper_channel_members;

-- name: ListRepeaterSources :many
SELECT * FROM meshmapper_repeater_sources ORDER BY source;

-- name: SaveRepeaterSource :exec
-- NULL etag/checked_at retain the last good list's state after an error or 304;
-- a new URL drops the old site's ETag.
INSERT INTO meshmapper_repeater_sources (source, url, etag, checked_at, attempted_at, next_attempt, last_error)
VALUES (@source, @url, sqlc.narg(etag)::text, sqlc.narg(checked_at)::timestamptz, @attempted_at, @next_attempt, @last_error)
ON CONFLICT (source) DO UPDATE SET
    url = EXCLUDED.url,
    etag = CASE WHEN meshmapper_repeater_sources.url = EXCLUDED.url
        THEN COALESCE(EXCLUDED.etag, meshmapper_repeater_sources.etag) ELSE EXCLUDED.etag END,
    checked_at = COALESCE(EXCLUDED.checked_at, meshmapper_repeater_sources.checked_at),
    attempted_at = EXCLUDED.attempted_at,
    next_attempt = EXCLUDED.next_attempt,
    last_error = EXCLUDED.last_error;

-- name: ReplaceRepeaters :exec
-- rows is a JSON array of {"key": hex, "data": {...}}; unchanged rows are not rewritten.
-- fetchedAt comes from the source's checked_at when read.
WITH incoming AS (
    SELECT decode(r->>'key', 'hex') AS public_key, (r->'data') - 'fetchedAt' AS data
    FROM jsonb_array_elements(@rows::jsonb) r
), removed AS (
    DELETE FROM meshmapper_repeaters m
    WHERE m.source = @source AND m.public_key NOT IN (SELECT public_key FROM incoming)
)
INSERT INTO meshmapper_repeaters (source, public_key, data)
SELECT @source, public_key, data FROM incoming
ON CONFLICT (source, public_key) DO UPDATE SET data = EXCLUDED.data
WHERE meshmapper_repeaters.data IS DISTINCT FROM EXCLUDED.data;

-- name: DeleteRepeaterSource :exec
WITH removed AS (DELETE FROM meshmapper_repeaters r WHERE r.source = @source)
DELETE FROM meshmapper_repeater_sources s WHERE s.source = @source;

-- name: ClearRepeaters :execrows
-- Keeps fetch timing so re-enabling still respects backoff; the ETag goes with the rows.
WITH reset AS (UPDATE meshmapper_repeater_sources SET etag = NULL, checked_at = NULL)
DELETE FROM meshmapper_repeaters;

-- name: ListZoneBoundaries :many
SELECT * FROM meshmapper_zone_boundaries ORDER BY iata;

-- name: SaveZoneBoundary :exec
-- NULL feature/etag/checked_at retain the last good boundary after an error or 304.
INSERT INTO meshmapper_zone_boundaries (iata, url, feature, etag, checked_at, attempted_at, next_attempt, last_error)
VALUES (@iata, @url, sqlc.narg(feature)::jsonb, sqlc.narg(etag)::text,
    sqlc.narg(checked_at)::timestamptz, @attempted_at, @next_attempt, @last_error)
ON CONFLICT (iata) DO UPDATE SET
    url = EXCLUDED.url,
    feature = COALESCE(EXCLUDED.feature, meshmapper_zone_boundaries.feature),
    etag = COALESCE(EXCLUDED.etag, meshmapper_zone_boundaries.etag),
    checked_at = COALESCE(EXCLUDED.checked_at, meshmapper_zone_boundaries.checked_at),
    attempted_at = EXCLUDED.attempted_at,
    next_attempt = EXCLUDED.next_attempt,
    last_error = EXCLUDED.last_error;

-- name: ListZoneLists :many
SELECT * FROM meshmapper_zone_lists ORDER BY country;

-- name: SaveZoneList :exec
-- NULL payload/etag/fetched_at retain the last good list after an error or 304.
INSERT INTO meshmapper_zone_lists (country, payload, etag, fetched_at, attempted_at, next_attempt, last_error)
VALUES (@country, sqlc.narg(payload)::jsonb, sqlc.narg(etag)::text,
    sqlc.narg(fetched_at)::timestamptz, @attempted_at, @next_attempt, @last_error)
ON CONFLICT (country) DO UPDATE SET
    payload = COALESCE(EXCLUDED.payload, meshmapper_zone_lists.payload),
    etag = COALESCE(EXCLUDED.etag, meshmapper_zone_lists.etag),
    fetched_at = COALESCE(EXCLUDED.fetched_at, meshmapper_zone_lists.fetched_at),
    attempted_at = EXCLUDED.attempted_at,
    next_attempt = EXCLUDED.next_attempt,
    last_error = EXCLUDED.last_error;

-- name: PruneZoneBoundaries :many
-- Drops imports for IATAs no longer configured, so their manual border returns.
DELETE FROM meshmapper_zone_boundaries WHERE NOT (iata = ANY(@keep::text[])) RETURNING iata;

-- Paths of flood adverts heard in the "to" areas, with where each sender says it is. The caller keeps the
-- senders that sit on the "from" side and tallies the hops.
-- name: ListAreaCarrierPaths :many
WITH heard AS (
  SELECT ps.packet_hash FROM packet_sites ps
  WHERE ps.iata = ANY(@to_iatas::bpchar[]) AND ps.payload_type = 4 AND ps.route_type IN (0, 1)
    AND ps.site_heard_at >= @since
  GROUP BY ps.packet_hash ORDER BY max(ps.site_heard_at) DESC LIMIT @max_packets
)
SELECT o.packet_hash, o.hash_size, o.hop_count, o.path_bytes, n.id AS sender_id, n.latitude, n.longitude
FROM heard h
JOIN packets p ON p.packet_hash = h.packet_hash
JOIN nodes n ON n.public_key = p.origin_pubkey
JOIN packet_observations o ON o.packet_hash = h.packet_hash
WHERE o.iata = ANY(@to_iatas::bpchar[]) AND o.heard_at >= @since AND o.hop_count >= 1 AND o.path_bytes IS NOT NULL
LIMIT @max_rows;

-- Relays known in the areas whose key starts with one of the bytes.
-- name: ListCarrierCandidates :many
SELECT DISTINCT ON (n.id) n.id, n.name, s.prefix_4, n.latitude, n.longitude
FROM node_short_ids s JOIN nodes n ON n.id = s.node_id
WHERE s.iata = ANY(@iatas::bpchar[]) AND s.prefix_1 = ANY(@first_bytes::bytea[]) AND n.node_type <> 1
ORDER BY n.id LIMIT @max_rows;

-- name: ListIATACentres :many
SELECT iata, approx_lat, approx_lng FROM iata_codes WHERE iata = ANY(@iatas::bpchar[]);

-- Where the observers last heard in the areas are, for an area with no position of its own.
-- name: ListAreaObserverPositions :many
SELECT o.last_iata AS iata, n.latitude, n.longitude
FROM observers o JOIN nodes n ON n.public_key = o.public_key
WHERE o.last_iata = ANY(@iatas::bpchar[]) AND n.latitude IS NOT NULL AND n.longitude IS NOT NULL
LIMIT @max_rows;

-- Flood packets heard on both sides in the window, newest first.
-- name: ListCrossingPackets :many
SELECT ps.packet_hash FROM packet_sites ps
WHERE ps.iata = ANY(@iatas::bpchar[]) AND ps.route_type IN (0, 1)
  AND ps.site_heard_at >= @since AND ps.site_heard_at < @until
GROUP BY ps.packet_hash
HAVING bool_or(ps.iata = ANY(@side_a::bpchar[])) AND bool_or(ps.iata = ANY(@side_b::bpchar[]))
ORDER BY max(ps.site_heard_at) DESC LIMIT @max_rows;

-- What the two sides heard of those packets. A trace keeps SNR bytes in its path, not hop hashes.
-- The area is compared as text so the planner reads the rows by packet alone: with a plain
-- comparison it also walks the area's whole time index (millions of entries) to AND the two.
-- name: ListCrossingObservations :many
SELECT o.packet_hash, o.iata, o.hash_size, o.hop_count, o.path_bytes, o.observer_id
FROM packet_observations o
WHERE o.packet_hash = ANY(@hashes::bytea[]) AND o.iata::text = ANY(@iatas::text[])
  AND o.payload_type IS DISTINCT FROM 9
LIMIT @max_rows;

-- Every node known in the areas, with the start of its key.
-- name: ListAreaCandidates :many
SELECT DISTINCT ON (n.id) n.id, n.name, n.node_type, s.prefix_4, n.latitude, n.longitude
FROM node_short_ids s JOIN nodes n ON n.id = s.node_id
WHERE s.iata = ANY(@iatas::bpchar[])
ORDER BY n.id LIMIT @max_rows;

-- An observer sits where the node with its key is; the catalogue says whether that node moves.
-- name: ListObserverPlaces :many
SELECT o.id, o.display_name, n.latitude, n.longitude,
  COALESCE((SELECT (m.data->>'carpeater')::boolean FROM meshmapper_repeaters m
     JOIN meshmapper_repeater_sources ms ON ms.source = m.source
   WHERE m.public_key = o.public_key AND ms.checked_at IS NOT NULL
   ORDER BY ms.checked_at DESC LIMIT 1), false)::boolean AS mobile
FROM observers o LEFT JOIN nodes n ON n.public_key = o.public_key
WHERE o.id = ANY(@ids::uuid[]);

-- name: ListPlacedIATACentres :many
SELECT iata, approx_lat, approx_lng FROM iata_codes WHERE approx_lat IS NOT NULL AND approx_lng IS NOT NULL;

-- name: GetReachNode :one
SELECT n.id, n.name, n.node_type, n.public_key, n.latitude, n.longitude,
  COALESCE((SELECT array_agg(ni.iata::text) FROM node_iatas ni WHERE ni.node_id = n.id), '{}')::text[] AS iatas
FROM nodes n WHERE n.id = @id;

-- Other relays known in the areas whose key starts with the same byte.
-- name: ListReachRivals :many
SELECT DISTINCT ON (n.id) n.id, s.prefix_4, n.latitude, n.longitude
FROM node_short_ids s JOIN nodes n ON n.id = s.node_id
WHERE s.iata = ANY(@iatas::bpchar[]) AND s.prefix_1 = @first_byte::bytea AND n.node_type <> 1 AND n.id <> @id
ORDER BY n.id LIMIT @max_rows;

-- Flood packets heard in the areas, in the given hours, whose first hop has one of the hashes,
-- newest first. Read through idx_observations_first_hop: the hours are the values of its first
-- column, and the area is compared as text so no other index is drawn in.
-- name: ListReachPackets :many
SELECT o.packet_hash FROM packet_observations o
JOIN packet_sites ps ON ps.packet_hash = o.packet_hash AND ps.iata = o.iata
WHERE date_bin('1 hour', o.heard_at, TIMESTAMPTZ '2000-01-01 00:00:00+00') = ANY(@hours::timestamptz[])
  AND substring(o.path_bytes from 1 for o.hash_size) = ANY(@first_hops::bytea[])
  AND o.hop_count >= 1 AND o.path_bytes IS NOT NULL AND o.payload_type IS DISTINCT FROM 9
  AND o.iata::text = ANY(@iatas::text[])
  AND ps.route_type IN (0, 1)
GROUP BY o.packet_hash ORDER BY max(o.heard_at) DESC LIMIT @max_rows;

-- Everywhere those packets were heard with that first hop.
-- name: ListReachObservations :many
SELECT o.packet_hash, o.iata, o.hash_size, o.hop_count, o.path_bytes, o.observer_id
FROM packet_observations o
WHERE o.packet_hash = ANY(@hashes::bytea[]) AND o.hop_count >= 1 AND o.path_bytes IS NOT NULL
  AND o.payload_type IS DISTINCT FROM 9
  AND substring(o.path_bytes from 1 for o.hash_size) = ANY(@first_hops::bytea[])
LIMIT @max_rows;
