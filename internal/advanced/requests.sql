-- Copyright 2026 Beacon Contributors
-- SPDX-License-Identifier: AGPL-3.0-or-later

CREATE TEMP TABLE floods ON COMMIT DROP AS
SELECT t,hash,src,dst,n,regions,assigned,date_trunc('hour',t) AS hour,
 CASE WHEN src IS NOT NULL AND dst IS NOT NULL AND assigned IS NOT NULL
 THEN extract(epoch FROM t-lag(t) OVER(PARTITION BY assigned,src,dst ORDER BY t,hash)) END gap
FROM facts f WHERE pt=0 AND rt IN(0,1);

ANALYZE floods;

INSERT INTO result SELECT CASE WHEN grouping(assigned)=1 THEN 'world' ELSE 'assigned' END,coalesce(assigned,''),
 jsonb_build_object('metric','pair','src',src,'dst',dst,'packets',count(*),'receptions',sum(n),
 'active_hours',count(DISTINCT hour),'max_regions',max(regions),'median_regions',percentile_cont(.5) WITHIN GROUP(ORDER BY regions),
 'median_local_gap_s',percentile_cont(.5) WITHIN GROUP(ORDER BY gap))
FROM floods,bounds WHERE t>=lo GROUP BY GROUPING SETS ((assigned,src,dst),(src,dst));

INSERT INTO result SELECT 'assigned',coalesce(assigned,''),to_jsonb(r)-'assigned' FROM (
 SELECT 'timing' metric,assigned,hour,extract(minute FROM t) AS minute,
 CASE WHEN src IS NULL OR dst IS NULL OR assigned IS NULL THEN 'missing'
 WHEN gap IS NULL THEN 'censored' WHEN gap>=3660 THEN '61+' ELSE 'matched' END status,
 CASE WHEN gap<3660 THEN floor(gap/60) END elapsed_minute,
 CASE WHEN gap<=3900 THEN round(gap/10)*10 END rounded_s,
 count(*) packets,count(*) FILTER(WHERE gap<60) short_gaps,count(*) FILTER(WHERE gap>3900) over_65
 FROM floods,bounds WHERE hours=72 AND t>=lo GROUP BY 2,3,4,5,6,7
) r;

-- Ordered worldwide cadence crosses assigned-region changes.
WITH sequence AS (
 SELECT src,dst,t,hour,n,extract(epoch FROM t-lag(t) OVER(PARTITION BY src,dst ORDER BY t,hash)) gap
 FROM floods WHERE src IS NOT NULL AND dst IS NOT NULL
)
INSERT INTO result SELECT 'world','',to_jsonb(r) FROM (
 SELECT 'cadence' metric,src,dst,count(*) packets,count(gap) intervals,sum(n) receptions,
 percentile_cont(.5) WITHIN GROUP(ORDER BY gap) median_s,
 percentile_cont(.1) WITHIN GROUP(ORDER BY gap) p10_s,
 percentile_cont(.9) WITHIN GROUP(ORDER BY gap) p90_s
 FROM sequence,bounds WHERE t>=lo AND hours=65 GROUP BY src,dst
) r;
