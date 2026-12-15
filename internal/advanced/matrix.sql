-- Copyright 2026 Beacon Contributors
-- SPDX-License-Identifier: AGPL-3.0-or-later

INSERT INTO result
SELECT CASE WHEN site IS NULL THEN 'world' ELSE 'hearing' END,coalesce(site,''),to_jsonb(r)-'site'
FROM (
 SELECT 'matrix' metric,NULL::text site,pt,rt,count(*) packets,count(n) observed,
 coalesce(sum(n),0) receptions,coalesce(sum(timed),0) timed,sum(ms) airtime_ms
 FROM facts GROUP BY pt,rt
 UNION ALL
 SELECT 'matrix',s.site,p.pt,p.rt,count(*),count(*),sum(s.n),sum(s.timed),sum(s.ms)
 FROM sites s JOIN cohort p USING(hash) GROUP BY s.site,p.pt,p.rt
) r;
-- Collapse hearing bins once. Only the small set of bins is grouped again for world.
WITH depth AS MATERIALIZED (
 SELECT CASE WHEN job<>'modes' THEN site END site,pt,rt,validity,
 CASE WHEN validity='valid' THEN depth END hops,CASE WHEN validity='valid' THEN width END hash_bytes,
 count(*) receptions,count(ms) timed,sum(ms) airtime_ms
 FROM observations,bounds GROUP BY 1,2,3,4,5,6
)
INSERT INTO result
SELECT CASE WHEN site IS NULL THEN 'world' ELSE 'hearing' END,coalesce(site,''),to_jsonb(r)-'site' FROM (
 SELECT 'cohort_depth' metric,d.* FROM depth d
 UNION ALL
 SELECT 'cohort_depth',NULL,pt,rt,validity,hops,hash_bytes,sum(receptions),sum(timed),sum(airtime_ms)
 FROM depth WHERE site IS NOT NULL GROUP BY 3,4,5,6,7
) r;

INSERT INTO result SELECT 'world','',to_jsonb(r) FROM (
 SELECT 'snapshot_load' metric,pt,rt,count(*) packets,sum(snapshot_count) receptions
 FROM cohort GROUP BY pt,rt
) r;
