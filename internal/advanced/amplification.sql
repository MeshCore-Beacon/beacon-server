-- Copyright 2026 Beacon Contributors
-- SPDX-License-Identifier: AGPL-3.0-or-later

-- Distinct byte strings retain their width. Repeated identifiers are evidence, not invalid lengths.
CREATE TEMP TABLE costs ON COMMIT DROP AS
WITH unique_paths AS (
 SELECT t,hash,path,width,depth,count(*) n,count(ms) timed,sum(ms) ms
 FROM observations,bounds WHERE rt IN(0,1) AND validity='valid' AND (hours=24 OR pt=5)
 GROUP BY t,hash,path,width,depth
), hops AS (
 SELECT t,hash,path,width,substring(path FROM i*width+1 FOR width) hop,count(*) copies
 FROM unique_paths CROSS JOIN LATERAL generate_series(0,depth-1) i GROUP BY 1,2,3,4,5
), relays AS (
 SELECT t,hash,count(DISTINCT hop)+1 tx,bool_or(copies>1) repeated FROM hops GROUP BY t,hash
), totals AS (
 SELECT t,hash,max(depth) hops,sum(n) receptions,sum(timed) timed,sum(ms)/nullif(sum(timed),0) mean_ms
 FROM unique_paths GROUP BY t,hash
)
SELECT p.pt,p.rt,p.rule,p.decoded,p.hdr+1+p.payload bytes,p.pt=4 AND p.payload<100 short_advert,
 hops,CASE WHEN hops=0 THEN '0' WHEN hops<=2 THEN '1-2' WHEN hops<=5 THEN '3-5' WHEN hops<=10 THEN '6-10'
 WHEN hops<=20 THEN '11-20' WHEN hops>20 THEN '21+' END band,
 coalesce(tx,1) tx,coalesce(repeated,false) repeated,receptions,timed,mean_ms*coalesce(tx,1)/1000 seconds
FROM cohort p LEFT JOIN totals USING(t,hash) LEFT JOIN relays USING(t,hash),bounds
WHERE p.rt IN (0,1) AND (hours=24 OR p.pt=5);

INSERT INTO result SELECT 'world','',to_jsonb(r) FROM (
 SELECT 'cost_quality' metric,pt,rt,short_advert,hops IS NULL no_path,seconds IS NULL untimed,repeated,count(*) packets
 FROM costs GROUP BY 2,3,4,5,6,7
) r;
INSERT INTO result SELECT 'world','',to_jsonb(r) FROM (
 SELECT 'cost' metric,pt,rt,band,rule,grouping(pt,rt,band,rule) level,count(*) packets,sum(receptions) receptions,sum(timed) timed,
 sum(tx) transmissions,sum(seconds) seconds,
 percentile_cont(0.5) WITHIN GROUP(ORDER BY tx) tx_p50,percentile_cont(0.9) WITHIN GROUP(ORDER BY tx) tx_p90,
 percentile_cont(0.5) WITHIN GROUP(ORDER BY seconds) seconds_p50,percentile_cont(0.9) WITHIN GROUP(ORDER BY seconds) seconds_p90
 FROM costs,bounds WHERE seconds IS NOT NULL AND NOT short_advert AND hours=24
 GROUP BY GROUPING SETS ((pt,rt,band,rule),(pt,band),(band),()) HAVING count(*)>0
) r;
INSERT INTO result SELECT 'world','',to_jsonb(r) FROM (
 SELECT 'classified_cost' metric,rule,rt,grouping(rt) all_routes,count(*) packets,sum(seconds) seconds,sum(tx) transmissions,
 percentile_cont(0.5) WITHIN GROUP(ORDER BY tx) tx_p50,percentile_cont(0.9) WITHIN GROUP(ORDER BY tx) tx_p90,
 percentile_cont(0.5) WITHIN GROUP(ORDER BY seconds) seconds_p50,percentile_cont(0.9) WITHIN GROUP(ORDER BY seconds) seconds_p90
 FROM costs,bounds WHERE seconds IS NOT NULL AND hours=48 AND rule IS NOT NULL
 GROUP BY GROUPING SETS ((rule,rt),(rule))
) r;
INSERT INTO result SELECT 'world','',to_jsonb(r) FROM (
 SELECT 'relays' metric,pt,rt,rule,hops,tx-1 relays,count(*) packets,sum(seconds) seconds
 FROM costs WHERE seconds IS NOT NULL AND NOT short_advert GROUP BY pt,rt,rule,hops,tx
) r;
INSERT INTO result SELECT 'world','',to_jsonb(r) FROM (
 SELECT 'advert_reach' metric,bytes,hops,short_advert,count(*) packets
 FROM costs WHERE pt=4 AND seconds IS NOT NULL GROUP BY bytes,hops,short_advert
) r;
