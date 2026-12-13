-- Copyright 2026 Beacon Contributors
-- SPDX-License-Identifier: AGPL-3.0-or-later

INSERT INTO result SELECT 'world','',to_jsonb(r) FROM (
 SELECT 'placement' metric,pt,rt,placement,count(*) packets,sum(n) receptions,sum(unknown_n) unknown_receptions
 FROM facts WHERE rt IN(0,1) GROUP BY pt,rt,placement
) r;
INSERT INTO result SELECT 'origin',assigned,to_jsonb(r)-'assigned' FROM (
 SELECT 'reach' metric,assigned,pt,rt,date_trunc('hour',f.t) AS hour,regions,count(*) packets,
 sum(f.n) receptions,sum(s.n) inside,sum(f.n-s.n-f.unknown_n) outside,sum(f.unknown_n) unknown_receptions
 FROM facts f JOIN sites s ON s.hash=f.hash AND s.t=f.t AND s.site=f.assigned
 WHERE f.rt IN(0,1) AND placement='placed' GROUP BY 2,3,4,5,6
) r;
INSERT INTO result SELECT 'origin',assigned,to_jsonb(r)-'assigned' FROM (
 SELECT 'edge' metric,assigned,pt,rt,site destination,count(*) packets,sum(s.n) receptions
 FROM facts f JOIN sites s USING(t,hash) WHERE f.rt IN(0,1) AND placement='placed' AND site<>assigned AND site<>''
 GROUP BY assigned,pt,rt,site
) r;
WITH strata AS (
 SELECT assigned,pt,date_trunc('hour',t) AS hour,rt,count(*) k,avg(n) load,avg(regions) reach
 FROM facts WHERE rt IN(0,1) AND placement='placed' GROUP BY 1,2,3,4 HAVING count(*)>=3
)
INSERT INTO result SELECT 'origin',assigned,jsonb_build_object('metric','matched','pt',pt,'hour',hour,
 'weight',least(a.k,b.k),'scoped_n',a.k,'plain_n',b.k,'scoped_load',a.load,'plain_load',b.load,
 'scoped_reach',a.reach,'plain_reach',b.reach)
FROM strata a JOIN strata b USING(assigned,pt,hour) WHERE a.rt=0 AND b.rt=1;
