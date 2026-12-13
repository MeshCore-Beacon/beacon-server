-- Copyright 2026 Beacon Contributors
-- SPDX-License-Identifier: AGPL-3.0-or-later

INSERT INTO result SELECT CASE WHEN site IS NULL THEN 'world' ELSE 'hearing' END,coalesce(site,''),to_jsonb(r)-'site' FROM (
 SELECT 'size' metric,site,pt,rt,hdr+1+payload bytes,pt=4 AND payload<100 short_advert,
 CASE WHEN pt=4 AND rt IN(0,1) THEN deepest END hops,
 count(*) packets,count(*) FILTER(WHERE hdr NOT IN(1,5) OR payload>184) anomalies
 FROM samples GROUP BY 2,3,4,5,6,7
) r;
INSERT INTO result SELECT 'world','',to_jsonb(r) FROM (
 SELECT 'diversity' metric,pt,rt,diversity,deepest,count(*) packets,sum(null_paths) null_paths,sum(empty_paths) empty_paths
 FROM facts WHERE rt IN(0,1) AND pt<>9 GROUP BY pt,rt,diversity,deepest
) r;

-- A hearing-region distribution charges only the observations in that region.
INSERT INTO result SELECT 'hearing',site,to_jsonb(r)-'site' FROM (
 SELECT 'local_path' metric,site,pt,rt,nearest,deepest,diversity,
 count(*) packets,sum(n) receptions,sum(timed) timed,sum(ms) airtime_ms,
 sum(null_paths) null_paths,sum(empty_paths) empty_paths
 FROM sites JOIN cohort USING(t,hash) WHERE rt IN(0,1) AND pt<>9
 GROUP BY site,pt,rt,nearest,deepest,diversity
) r;
