-- Copyright 2026 Beacon Contributors
-- SPDX-License-Identifier: AGPL-3.0-or-later

-- Group before expanding paths. The world union must deduplicate across sites.
CREATE TEMP TABLE costs ON COMMIT DROP AS
WITH unique_paths AS (
 SELECT t,hash,grouping(site) worldwide,coalesce(site,'') region,path,width,depth,
 count(*) n,count(ms) timed,sum(ms) ms,
 CASE WHEN count(rejected_airtime)=count(*) THEN count(*) FILTER(WHERE rejected_airtime) END rejected
 FROM observations,bounds WHERE rt IN(0,1) AND validity='valid' AND (hours=24 OR pt=5)
 GROUP BY t,hash,path,width,depth,GROUPING SETS ((site),())
), hops AS (
 SELECT t,hash,worldwide,region,path,width,substring(path FROM i*width+1 FOR width) hop,count(*) copies
 FROM unique_paths CROSS JOIN LATERAL generate_series(0,depth-1) i GROUP BY 1,2,3,4,5,6,7
), relays AS (
 SELECT t,hash,worldwide,region,count(DISTINCT hop)+1 tx,bool_or(copies>1) repeated
 FROM hops GROUP BY t,hash,worldwide,region
), totals AS (
 SELECT t,hash,worldwide,region,max(depth) hops,sum(n) receptions,sum(timed) timed,sum(ms)/nullif(sum(timed),0) mean_ms,
 CASE WHEN count(rejected)=count(*) THEN sum(rejected) END rejected_airtime
 FROM unique_paths GROUP BY t,hash,worldwide,region
), packets AS (
 SELECT t,hash,(site IS NULL)::int worldwide,coalesce(site,'') region,pt,rt,rule,hdr+1+payload bytes,
 pt=4 AND payload<100 short_advert,coalesce(n,0) all_receptions
 FROM samples,bounds WHERE rt IN(0,1) AND (hours=24 OR pt=5)
)
SELECT worldwide,region,pt,rt,rule,bytes,short_advert,hops,
 CASE WHEN hops=0 THEN '0' WHEN hops<=2 THEN '1-2' WHEN hops<=5 THEN '3-5' WHEN hops<=10 THEN '6-10'
 WHEN hops<=20 THEN '11-20' WHEN hops>20 THEN '21+' END band,
 coalesce(tx,1) tx,coalesce(repeated,false) repeated,coalesce(receptions,0) receptions,coalesce(timed,0) timed,
 all_receptions-coalesce(receptions,0) invalid_receptions,CASE WHEN hops IS NULL THEN 0 ELSE rejected_airtime END rejected_airtime,
 mean_ms*coalesce(tx,1)/1000 seconds
FROM packets LEFT JOIN totals USING(t,hash,worldwide,region) LEFT JOIN relays USING(t,hash,worldwide,region);

INSERT INTO result SELECT CASE WHEN worldwide=1 THEN 'world' ELSE 'hearing' END,region,to_jsonb(r)-'worldwide'-'region' FROM (
 SELECT 'cost_quality' metric,worldwide,region,pt,rt,rule,short_advert,hops IS NULL no_path,seconds IS NULL untimed,repeated,
 count(*) packets,count(seconds) measured_packets,count(*) FILTER(WHERE seconds IS NULL OR short_advert IS NOT FALSE) rejected_packets,
 sum(receptions) receptions,sum(timed) timed,sum(invalid_receptions) invalid_receptions,
 CASE WHEN count(rejected_airtime)=count(*) THEN sum(rejected_airtime) END rejected_airtime
 FROM costs GROUP BY 2,3,4,5,6,7,8,9,10
) r;
INSERT INTO result SELECT CASE WHEN worldwide=1 THEN 'world' ELSE 'hearing' END,region,to_jsonb(r)-'worldwide'-'region' FROM (
 SELECT 'cost' metric,worldwide,region,pt,rt,band,rule,grouping(pt,rt,band,rule) level,
 count(*) packets,sum(receptions) receptions,sum(timed) timed,sum(invalid_receptions) invalid_receptions,
 CASE WHEN count(rejected_airtime)=count(*) THEN sum(rejected_airtime) END rejected_airtime,
 sum(tx) transmissions,sum(seconds) seconds,
 percentile_cont(0.5) WITHIN GROUP(ORDER BY tx) tx_p50,percentile_cont(0.9) WITHIN GROUP(ORDER BY tx) tx_p90,
 percentile_cont(0.5) WITHIN GROUP(ORDER BY seconds) seconds_p50,percentile_cont(0.9) WITHIN GROUP(ORDER BY seconds) seconds_p90
 FROM costs,bounds WHERE seconds IS NOT NULL AND NOT short_advert AND hours=24
 GROUP BY worldwide,region,GROUPING SETS ((pt,rt,band,rule),(pt,band),(band),())
) r;
INSERT INTO result SELECT CASE WHEN worldwide=1 THEN 'world' ELSE 'hearing' END,region,to_jsonb(r)-'worldwide'-'region' FROM (
 SELECT 'classified_cost' metric,worldwide,region,rule,rt,grouping(rt) all_routes,count(*) packets,
 sum(receptions) receptions,sum(timed) timed,sum(seconds) seconds,sum(tx) transmissions,
 percentile_cont(0.5) WITHIN GROUP(ORDER BY tx) tx_p50,percentile_cont(0.9) WITHIN GROUP(ORDER BY tx) tx_p90,
 percentile_cont(0.5) WITHIN GROUP(ORDER BY seconds) seconds_p50,percentile_cont(0.9) WITHIN GROUP(ORDER BY seconds) seconds_p90
 FROM costs,bounds WHERE seconds IS NOT NULL AND hours=48 AND rule IS NOT NULL
 GROUP BY worldwide,region,rule,GROUPING SETS ((rt),())
) r;
INSERT INTO result SELECT CASE WHEN worldwide=1 THEN 'world' ELSE 'hearing' END,region,to_jsonb(r)-'worldwide'-'region' FROM (
 SELECT 'relays' metric,worldwide,region,pt,rt,rule,hops,tx-1 relays,count(*) packets,sum(seconds) seconds
 FROM costs WHERE seconds IS NOT NULL AND NOT short_advert GROUP BY worldwide,region,pt,rt,rule,hops,tx
) r;
INSERT INTO result SELECT CASE WHEN worldwide=1 THEN 'world' ELSE 'hearing' END,region,to_jsonb(r)-'worldwide'-'region' FROM (
 SELECT 'advert_reach' metric,worldwide,region,bytes,hops,short_advert,count(*) packets
 FROM costs WHERE pt=4 AND seconds IS NOT NULL GROUP BY worldwide,region,bytes,hops,short_advert
) r;
