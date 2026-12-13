-- Copyright 2026 Beacon Contributors
-- SPDX-License-Identifier: AGPL-3.0-or-later

INSERT INTO result
SELECT 'hearing',upper(trim(iata)),jsonb_build_object('metric','receptions','receptions',observation_count,'solar_offset_h',round(approx_lng/15.0))
FROM analytics_hourly_iata_observations a LEFT JOIN iata_codes c USING(iata),bounds WHERE hour=lo
UNION ALL
SELECT 'hearing',upper(trim(iata)),jsonb_build_object('metric','payload','pt',payload_type,'receptions',count)
FROM analytics_hourly_payload_breakdown,bounds WHERE hour=lo
UNION ALL
SELECT 'hearing',upper(trim(iata)),jsonb_build_object('metric','identity','observer',pg_temp.alias(observer_id::text),'receptions',observation_count)
FROM analytics_hourly_observer_identity,bounds WHERE hour=lo
UNION ALL
SELECT 'world','',jsonb_build_object('metric','load','observer',pg_temp.alias(observer_id::text),'pt',payload_type,
 'receptions',observations,'timed',airtime_n,'airtime_ms',airtime_ms)
FROM analytics_hourly_observer_activity,bounds WHERE hour=lo
UNION ALL
SELECT 'hearing',upper(trim(iata)),jsonb_build_object('metric','paths','category',category,'width',hash_bytes,'depth',entries,'receptions',receptions)
FROM analytics_hourly_paths,bounds WHERE hour=lo
UNION ALL
SELECT 'world','',jsonb_build_object('metric','packet_hours','sites',iatas,'packet_hours',packets)
FROM analytics_hourly_packet_sets,bounds WHERE hour=lo
UNION ALL
SELECT 'world','',jsonb_build_object('metric','advert_hours','sites',iatas,'node',pg_temp.alias(origin_pubkey::text),
 'packet_hours',advert_packets,'flood',flood_packets,'direct',direct_packets)
FROM analytics_hourly_advert_sets,bounds WHERE hour=lo
UNION ALL
SELECT 'hearing',upper(trim(iata)),jsonb_build_object('metric','advert_hearings','node',pg_temp.alias(origin_pubkey::text),
 'node_type',node_type,'receptions',observations)
FROM analytics_hourly_advert_hearings,bounds WHERE hour=lo
UNION ALL
SELECT 'world','',jsonb_build_object('metric','scope_hours','sites',iatas,'scope',scope_id,'packet_hours',packets)
FROM analytics_hourly_scope_sets,bounds WHERE hour=lo
UNION ALL
SELECT 'hearing',upper(trim(iata)),jsonb_build_object('metric','scope_observer','scope',scope_id,'observer',pg_temp.alias(observer_id::text))
FROM analytics_hourly_scope_observers,bounds WHERE hour=lo
UNION ALL
SELECT 'hearing',upper(trim(iata)),jsonb_build_object('metric','scope_node','scope',scope_id,'node',pg_temp.alias(origin_pubkey::text))
FROM analytics_hourly_scope_nodes,bounds WHERE hour=lo;
