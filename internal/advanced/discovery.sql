-- Copyright 2026 Beacon Contributors
-- SPDX-License-Identifier: AGPL-3.0-or-later

INSERT INTO result SELECT 'world','',to_jsonb(r) FROM (
 SELECT 'control' metric,subtype,count(*) packets,count(*) FILTER(WHERE tag IS NULL) missing_tag,
 sum(n) receptions,sum(ms) airtime_ms,sum(timed) timed
 FROM facts WHERE rt=2 AND pt=11 GROUP BY subtype
) r;
WITH tags AS (
 SELECT tag,count(*) FILTER(WHERE subtype='DISCOVER_REQ') requests,
 count(*) FILTER(WHERE subtype='DISCOVER_REQ' AND timed>0) measured_requests,
 count(*) FILTER(WHERE timed>0) tx,sum(ms/nullif(timed,0))/1000 seconds
 FROM facts WHERE rt=2 AND pt=11 AND subtype IN('DISCOVER_REQ','DISCOVER_RESP') AND tag IS NOT NULL GROUP BY tag
), samples AS (
 SELECT requests>1 collision,measured_requests>0 measured,requests=0 response_only,tx,seconds,0 estimate_ms FROM tags
 UNION ALL
 SELECT requests>1,measured_requests>0,requests=0,tx+(measured_requests=0)::int,
 seconds+CASE WHEN measured_requests=0 THEN estimate/1000.0 ELSE 0 END,estimate
 FROM tags,bounds WHERE estimate>0 AND tx>0
)
INSERT INTO result SELECT 'world','',to_jsonb(r) FROM (
 SELECT 'discovery' metric,estimate_ms,measured,collision,response_only,grouping(measured,collision) level,
 count(*) tags,count(seconds) timed_tags,sum(seconds) seconds,sum(tx) transmissions,
 percentile_cont(0.5) WITHIN GROUP(ORDER BY tx) FILTER(WHERE seconds IS NOT NULL) tx_p50,
 percentile_cont(0.9) WITHIN GROUP(ORDER BY tx) FILTER(WHERE seconds IS NOT NULL) tx_p90,
 percentile_cont(0.5) WITHIN GROUP(ORDER BY seconds) seconds_p50,percentile_cont(0.9) WITHIN GROUP(ORDER BY seconds) seconds_p90
 FROM samples GROUP BY GROUPING SETS ((estimate_ms,measured,collision,response_only),(estimate_ms,measured),(estimate_ms))
) r;
