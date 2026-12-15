-- Copyright 2026 Beacon Contributors
-- SPDX-License-Identifier: AGPL-3.0-or-later

WITH totals AS (
 SELECT origin_pubkey,sum(advert_packets) packet_hours,sum(flood_packets) flood,sum(direct_packets) direct,
 count(DISTINCT hour) FILTER(WHERE flood_packets>0) active_hours
 FROM analytics_hourly_advert_sets,bounds WHERE hour>=lo AND hour<hi GROUP BY origin_pubkey
), sites AS (
 SELECT origin_pubkey,upper(trim(iata)) site,sum(observations) receptions
 FROM analytics_hourly_advert_hearings,bounds WHERE hour>=lo AND hour<hi GROUP BY 1,2
), ranked AS (
 SELECT DISTINCT ON(origin_pubkey) * FROM sites WHERE site<>'' ORDER BY origin_pubkey,receptions DESC,site
)
INSERT INTO result SELECT 'world','',jsonb_build_object('metric','advertisers','node',pg_temp.alias(t.origin_pubkey::text),
 'node_type',n.node_type,'name',CASE WHEN labels THEN n.name END,'packet_hours',packet_hours,'flood',flood,'direct',direct,
 'active_hours',active_hours,'dominant',site,'dominant_receptions',receptions)
FROM totals t LEFT JOIN ranked USING(origin_pubkey) LEFT JOIN nodes n ON n.public_key=t.origin_pubkey,bounds;
