-- Copyright 2026 Beacon Contributors
-- SPDX-License-Identifier: AGPL-3.0-or-later

-- Preaggregate each advertised key once per hearing site for both cohorts.
CREATE TEMP TABLE advertised ON COMMIT DROP AS
SELECT upper(trim(iata)) site,encode(substring(origin_pubkey FROM 1 FOR 1),'hex') prefix,origin_pubkey,
 sum(observations) receptions,CASE WHEN labels THEN max(name) END label
FROM analytics_hourly_advert_hearings,bounds
WHERE hour>=hi-interval '168 hours' AND hour<hi AND trim(iata)<>''
GROUP BY 1,2,3,labels;
ANALYZE advertised;

-- Every assigned pair contributes once per side, including zero matches.
WITH matches AS (
 SELECT site,prefix,count(*) n FROM advertised GROUP BY site,prefix
), eligible AS (
 SELECT DISTINCT assigned,src,dst FROM floods
 WHERE assigned IS NOT NULL AND src IS NOT NULL AND dst IS NOT NULL
), histogram AS (
 SELECT assigned,side,coalesce(m.n,0) matches,count(*) pairs
 FROM eligible CROSS JOIN LATERAL (VALUES ('src',src),('dst',dst)) v(side,prefix)
 LEFT JOIN matches m ON m.site=assigned AND m.prefix=v.prefix
 GROUP BY 1,2,3
)
INSERT INTO result SELECT 'assigned',assigned,jsonb_build_object('metric','prefix_multiplicity','side',side,
 'matches',matches,'pairs',pairs,'eligible_pairs',sum(pairs) OVER(PARTITION BY assigned,side),'hearing_sites',ARRAY[assigned])
FROM histogram;

WITH ranked AS (
 SELECT l.assigned,l.src,l.dst,d.site,row_number() OVER(PARTITION BY l.assigned,l.src,l.dst ORDER BY sum(d.receptions) DESC,d.site) position
 FROM leaders l JOIN distribution d USING(src,dst)
 WHERE d.site<>'' AND (l.assigned IS NULL OR d.assigned=l.assigned)
 GROUP BY l.assigned,l.src,l.dst,d.site
), hearing AS (
 SELECT assigned,src,dst,array_agg(site ORDER BY position) sites
 FROM ranked WHERE position<=4 GROUP BY assigned,src,dst
), candidates AS (
 SELECT r.assigned,r.src,r.dst,side,h.origin_pubkey,sum(h.receptions) receptions,max(h.label) label
 FROM ranked r CROSS JOIN LATERAL (VALUES ('src',src),('dst',dst)) v(side,prefix)
 JOIN advertised h ON h.site=r.site AND h.prefix=v.prefix
 WHERE position<=4
 GROUP BY 1,2,3,4,5
)
INSERT INTO result SELECT CASE WHEN l.assigned IS NULL THEN 'world' ELSE 'assigned' END,coalesce(l.assigned,''),
 jsonb_build_object('metric','candidates','src',l.src,'dst',l.dst,'side',v.side,
 'rank',l.position,'eligible_pairs',l.eligible_pairs,'hearing_sites',coalesce(h.sites,'{}'::text[]),
 'matches',count(c.origin_pubkey),'labels',CASE WHEN labels AND l.assigned IS NULL THEN coalesce(jsonb_agg(jsonb_build_object('name',label,'receptions',c.receptions)
 ORDER BY c.receptions DESC,c.origin_pubkey) FILTER(WHERE c.origin_pubkey IS NOT NULL),'[]'::jsonb) END)
FROM leaders l CROSS JOIN (VALUES ('src'),('dst')) v(side)
LEFT JOIN hearing h ON h.src=l.src AND h.dst=l.dst AND h.assigned IS NOT DISTINCT FROM l.assigned
LEFT JOIN candidates c ON c.src=l.src AND c.dst=l.dst AND c.side=v.side AND c.assigned IS NOT DISTINCT FROM l.assigned,bounds
GROUP BY l.assigned,l.src,l.dst,l.position,l.eligible_pairs,h.sites,v.side,labels;
