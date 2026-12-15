-- Copyright 2026 Beacon Contributors
-- SPDX-License-Identifier: AGPL-3.0-or-later

CREATE TEMP TABLE heard ON COMMIT DROP AS
SELECT o.heard_at heard,p.first_heard_at t,o.packet_hash hash,upper(trim(o.iata)) site,
 CASE WHEN o.airtime_ms >= 0 AND o.airtime_ms < 'Infinity'::real THEN o.airtime_ms::float8 END ms,
 CASE WHEN p.payload_type=9 THEN 'trace'
 WHEN (o.path_length_byte BETWEEN 0 AND 191) IS NOT TRUE THEN 'length'
 WHEN (o.hash_size=1+(o.path_length_byte>>6)) IS NOT TRUE THEN 'width'
 WHEN (o.hop_count=(o.path_length_byte&63)) IS NOT TRUE THEN 'depth'
 WHEN o.hash_size::int*o.hop_count>64 THEN 'oversize'
 WHEN coalesce(octet_length(o.path_bytes),0)<>o.hash_size::int*o.hop_count THEN 'bytes'
 ELSE 'valid' END validity, o.hop_count depth,o.hash_size width,o.path_bytes path,
 o.observer_id,p.payload_type pt,p.route_type rt,o.airtime_ms IS NOT NULL supplied
-- Probe the packet key for this hour only. The lateral lookup lets PostgreSQL
-- memoize repeated hashes without hashing the entire retained packet table.
FROM packet_observations o JOIN LATERAL (
 SELECT first_heard_at,payload_type,route_type FROM packets WHERE packet_hash=o.packet_hash LIMIT 1
) p ON true
WHERE o.heard_at>=(SELECT lo FROM bounds) AND o.heard_at<(SELECT hi FROM bounds);

INSERT INTO result
SELECT 'hearing',site,to_jsonb(r)-'site' FROM (
 SELECT 'activity' metric,site,pg_temp.alias(observer_id::text) observer,pt,rt,count(*) receptions,
 count(ms) timed,sum(ms) airtime_ms,count(*) FILTER(WHERE supplied AND ms IS NULL) rejected_airtime,
 count(*) FILTER(WHERE validity='valid' AND depth>0) routed,
 count(*) FILTER(WHERE validity='valid' AND depth>0 AND width>1) multibyte
 FROM heard GROUP BY site,observer_id,pt,rt
) r;
INSERT INTO result
SELECT CASE WHEN site IS NULL THEN 'world' ELSE 'hearing' END,coalesce(site,''),to_jsonb(r)-'site' FROM (
 SELECT 'depth' metric,site,pt,rt,validity,CASE WHEN validity='valid' THEN depth END hops,
 CASE WHEN validity='valid' THEN width END hash_bytes,count(*) receptions,count(ms) timed,sum(ms) airtime_ms
 FROM heard GROUP BY GROUPING SETS ((site,pt,rt,validity,6,7),(pt,rt,validity,6,7))
) r;
