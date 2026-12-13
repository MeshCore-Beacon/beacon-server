-- Copyright 2026 Beacon Contributors
-- SPDX-License-Identifier: AGPL-3.0-or-later

INSERT INTO result SELECT 'world','',to_jsonb(r) FROM (
 SELECT 'channel' metric,channel,decoded,rule,rt,count(*) packets,sum(n) receptions,sum(ms) airtime_ms,sum(timed) timed
 FROM facts WHERE pt=5 GROUP BY channel,decoded,rule,rt
) r;
INSERT INTO result SELECT 'world','',to_jsonb(r) FROM (
 SELECT 'span' metric,pt,rt,n=1 singleton,
 CASE WHEN n IS NULL THEN NULL ELSE width_bucket(extract(epoch FROM last_seen-t)::float8,ARRAY[0,1,2,5,10,30,60]::float8[]) END bin,
 count(*) packets FROM facts WHERE rt IN(0,1) GROUP BY 2,3,4,5
) r;
INSERT INTO result SELECT 'world','',to_jsonb(r) FROM (
 SELECT 'first_advert' metric,pg_temp.alias(origin::text) node,rt,count(*) packets,count(DISTINCT date_trunc('hour',t)) active_hours,
 sum(n) receptions FROM facts WHERE pt=4 GROUP BY origin,rt
) r;
WITH adverts AS (
 SELECT t,rt,origin,lag(t) OVER(PARTITION BY origin ORDER BY t,hash) prev FROM facts WHERE pt=4 AND origin IS NOT NULL
)
INSERT INTO result SELECT 'world','',jsonb_build_object('metric','advert_gap','rt',rt,'seconds',floor(extract(epoch FROM t-prev)),'packets',count(*))
FROM adverts GROUP BY rt,floor(extract(epoch FROM t-prev));

INSERT INTO result SELECT 'hearing',site,to_jsonb(r)-'site' FROM (
 SELECT 'channel' metric,site,channel,decoded,rule,rt,count(*) packets,sum(n) receptions,sum(ms) airtime_ms,sum(timed) timed
 FROM sites JOIN cohort USING(t,hash) WHERE pt=5 GROUP BY site,channel,decoded,rule,rt
) r;
INSERT INTO result SELECT 'hearing',site,to_jsonb(r)-'site' FROM (
 SELECT 'first_advert' metric,site,pg_temp.alias(origin::text) node,rt,count(*) packets,
 count(DISTINCT date_trunc('hour',t)) active_hours,sum(n) receptions
 FROM sites JOIN cohort USING(t,hash) WHERE pt=4 GROUP BY site,origin,rt
) r;

INSERT INTO result SELECT 'world','',to_jsonb(r) FROM (
 SELECT 'snapshot_span' metric,pt,rt,snapshot_count=1 singleton,
 width_bucket(extract(epoch FROM snapshot_last-t)::float8,ARRAY[0,1,2,5,10,30,60]::float8[]) bin,
 count(*) packets,sum(snapshot_count) receptions
 FROM facts WHERE rt IN(0,1) GROUP BY 2,3,4,5
) r;
