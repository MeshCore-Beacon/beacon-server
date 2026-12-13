-- Copyright 2026 Beacon Contributors
-- SPDX-License-Identifier: AGPL-3.0-or-later

WITH earlier AS (
 SELECT t,rt,src,dst,assigned,n,
 max(t) FILTER(WHERE rt IN(2,3)) OVER(PARTITION BY assigned,src,dst ORDER BY t GROUPS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) local_t,
 max(t) FILTER(WHERE rt IN(2,3)) OVER(PARTITION BY src,dst ORDER BY t GROUPS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) ordered_t,
 max(t) FILTER(WHERE rt IN(2,3)) OVER(PARTITION BY least(src,dst),greatest(src,dst) ORDER BY t GROUPS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) either_t
 FROM facts WHERE pt=0 AND src IS NOT NULL AND dst IS NOT NULL AND assigned IS NOT NULL
)
INSERT INTO result SELECT 'assigned',assigned,to_jsonb(r)-'assigned' FROM (
 SELECT 'earlier_direct' metric,assigned,kind,
 CASE WHEN prior IS NULL THEN 'none' WHEN t-prior<=interval '10 min' THEN '10m'
 WHEN t-prior<=interval '60 min' THEN '60m' ELSE 'long' END bin,count(*) packets,sum(n) receptions
 FROM earlier CROSS JOIN LATERAL (VALUES ('local',local_t),('ordered',ordered_t),('unordered',either_t)) v(kind,prior)
 WHERE rt IN (0,1) GROUP BY 2,3,4
) r;
