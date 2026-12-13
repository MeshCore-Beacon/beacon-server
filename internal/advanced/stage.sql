-- Copyright 2026 Beacon Contributors
-- SPDX-License-Identifier: AGPL-3.0-or-later

DELETE FROM advanced_hearings USING bounds WHERE heard>=lo AND heard<hi;
DELETE FROM advanced_packets USING bounds WHERE t>=lo AND t<hi;
INSERT INTO advanced_hearings
SELECT heard,t,hash,site,ms,validity,depth,width,CASE WHEN keep_paths AND validity='valid' THEN path END,supplied AND ms IS NULL
FROM heard,bounds;
INSERT INTO advanced_packets
SELECT p.first_heard_at,p.packet_hash,p.payload_type,p.route_type,p.origin_pubkey,p.scope_id,
 octet_length(p.raw_header),octet_length(p.raw_payload),
 CASE WHEN octet_length(p.channel_hash)=1 THEN encode(p.channel_hash,'hex') END,m.packet_hash IS NOT NULL,
 (SELECT r->>'ID' FROM jsonb_array_elements(rules) r
 WHERE m.channel_id=(r->>'Channel')::bigint AND starts_with(m.content,r->>'Prefix') LIMIT 1),
 CASE WHEN req AND p.payload_type=0 AND p.parsed_payload->>'sourceHash' ~ '^[0-9a-fA-F]{2}$' THEN lower(p.parsed_payload->>'sourceHash') END,
 CASE WHEN req AND p.payload_type=0 AND p.parsed_payload->>'destinationHash' ~ '^[0-9a-fA-F]{2}$' THEN lower(p.parsed_payload->>'destinationHash') END,
 CASE WHEN p.payload_type=11 AND coalesce(p.parsed_payload->>'subType',p.parsed_payload->>'type') ~ '^[A-Z0-9_]{1,32}$'
 THEN coalesce(p.parsed_payload->>'subType',p.parsed_payload->>'type') END,
 CASE WHEN compare AND p.payload_type=11 AND length(p.parsed_payload->>'tag') BETWEEN 1 AND 64 THEN p.parsed_payload->>'tag' END,
 p.last_heard_at,p.observation_count
FROM packets p LEFT JOIN LATERAL (
 SELECT packet_hash,channel_id,content FROM channel_messages
 WHERE p.payload_type=5 AND packet_hash=p.packet_hash LIMIT 1
) m ON true,bounds
WHERE p.first_heard_at>=(SELECT lo FROM bounds) AND p.first_heard_at<(SELECT hi FROM bounds);

INSERT INTO result
SELECT 'world','',to_jsonb(r) FROM (
 SELECT 'first' metric,pt,rt,scope_id,count(*) packets,count(*) FILTER(WHERE hdr NOT IN (1,5) OR payload>184) anomalies
 FROM advanced_packets,bounds WHERE t>=lo AND t<hi GROUP BY pt,rt,scope_id
) r;
