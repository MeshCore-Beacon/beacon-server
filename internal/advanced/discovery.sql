-- Copyright 2026 Beacon Contributors
-- SPDX-License-Identifier: AGPL-3.0-or-later

-- All payloads and routes share the comparison tail, including untimed receptions.
INSERT INTO result SELECT CASE WHEN site IS NULL THEN 'world' ELSE 'hearing' END,coalesce(site,''),to_jsonb(r)-'site' FROM (
 SELECT 'comparison_load' metric,site,pt,rt,count(*) packets,count(n) observed,coalesce(sum(n),0) receptions,
 coalesce(sum(timed),0) timed,sum(ms) airtime_ms
 FROM samples GROUP BY site,pt,rt
) r;

INSERT INTO result SELECT CASE WHEN site IS NULL THEN 'world' ELSE 'hearing' END,coalesce(site,''),to_jsonb(r)-'site' FROM (
 SELECT 'control' metric,site,subtype,count(*) packets,count(*) FILTER(WHERE tag IS NULL) missing_tag,
 sum(n) receptions,sum(ms) airtime_ms,sum(timed) timed
 FROM samples WHERE rt=2 AND pt=11 GROUP BY site,subtype
) r;
WITH tags AS (
 SELECT site,tag,count(*) FILTER(WHERE subtype='DISCOVER_REQ') requests,
 count(*) FILTER(WHERE subtype='DISCOVER_RESP') responses,
 count(*) FILTER(WHERE subtype='DISCOVER_REQ' AND timed>0) measured_requests,
 count(*) FILTER(WHERE timed>0) tx,sum(ms/nullif(timed,0))/1000 seconds
 FROM samples WHERE rt=2 AND pt=11 AND subtype IN('DISCOVER_REQ','DISCOVER_RESP') AND tag IS NOT NULL GROUP BY site,tag
), exchanges AS (
 SELECT site,requests>1 collision,measured_requests>0 measured,requests=0 response_only,responses=0 request_only,
 tx,seconds,0 estimate_ms,false inferred FROM tags
 UNION ALL
 SELECT site,requests>1,measured_requests>0,requests=0,responses=0,tx+(measured_requests=0)::int,
 seconds+CASE WHEN measured_requests=0 THEN estimate/1000.0 ELSE 0 END,estimate,measured_requests=0
 FROM tags,bounds WHERE estimate>0 AND tx>0
)
INSERT INTO result SELECT CASE WHEN site IS NULL THEN 'world' ELSE 'hearing' END,coalesce(site,''),to_jsonb(r)-'site' FROM (
 SELECT 'discovery' metric,site,estimate_ms,measured,collision,response_only,request_only,grouping(measured,collision) level,
 count(*) tags,count(seconds) timed_tags,count(*) FILTER(WHERE inferred) inferred_requests,
 count(*) FILTER(WHERE request_only) request_only_tags,count(*) FILTER(WHERE response_only) response_only_tags,
 sum(seconds) seconds,sum(tx) transmissions,
 percentile_cont(0.5) WITHIN GROUP(ORDER BY tx) FILTER(WHERE seconds IS NOT NULL) tx_p50,
 percentile_cont(0.9) WITHIN GROUP(ORDER BY tx) FILTER(WHERE seconds IS NOT NULL) tx_p90,
 percentile_cont(0.5) WITHIN GROUP(ORDER BY seconds) seconds_p50,percentile_cont(0.9) WITHIN GROUP(ORDER BY seconds) seconds_p90
 FROM exchanges GROUP BY site,estimate_ms,GROUPING SETS ((measured,collision,response_only,request_only),(measured),())
) r;
