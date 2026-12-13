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
 FROM sites s JOIN cohort p USING(t,hash) GROUP BY s.site,p.pt,p.rt
) r;
INSERT INTO result
SELECT CASE WHEN site IS NULL THEN 'world' ELSE 'hearing' END,coalesce(site,''),to_jsonb(r)-'site' FROM (
 SELECT 'cohort_depth' metric,site,pt,rt,validity,CASE WHEN validity='valid' THEN depth END hops,
 CASE WHEN validity='valid' THEN width END hash_bytes,count(*) receptions,count(ms) timed,sum(ms) airtime_ms
 FROM observations,bounds GROUP BY GROUPING SETS ((2,3,4,5,6,7),(3,4,5,6,7)),hours
 HAVING grouping(site)=1 OR hours IN(24,48)
) r;

INSERT INTO result SELECT 'world','',to_jsonb(r) FROM (
 SELECT 'snapshot_load' metric,pt,rt,count(*) packets,sum(snapshot_count) receptions
 FROM cohort GROUP BY pt,rt
) r;
