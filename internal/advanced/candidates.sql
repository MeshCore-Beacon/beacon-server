-- Copyright 2026 Beacon Contributors
-- SPDX-License-Identifier: AGPL-3.0-or-later

WITH ranked AS (
 SELECT src,dst,site,row_number() OVER(PARTITION BY src,dst ORDER BY sum(receptions) DESC,site) position
 FROM distribution WHERE site<>'' GROUP BY src,dst,site
), candidates AS (
 SELECT r.src,r.dst,side,h.origin_pubkey,sum(h.observations) receptions,max(h.name) label
 FROM ranked r CROSS JOIN LATERAL (VALUES ('src',src),('dst',dst)) v(side,prefix)
 JOIN analytics_hourly_advert_hearings h ON upper(trim(h.iata))=r.site AND encode(substring(h.origin_pubkey FROM 1 FOR 1),'hex')=prefix,bounds
 WHERE position<=4 AND hour>=hi-interval '168 hours' AND hour<hi
 GROUP BY 1,2,3,4
)
INSERT INTO result SELECT 'world','',jsonb_build_object('metric','candidates','src',l.src,'dst',l.dst,'side',v.side,
 'matches',count(c.origin_pubkey),'labels',CASE WHEN labels THEN coalesce(jsonb_agg(jsonb_build_object('name',label,'receptions',c.receptions)
 ORDER BY c.receptions DESC,c.origin_pubkey) FILTER(WHERE c.origin_pubkey IS NOT NULL),'[]'::jsonb) END)
FROM leaders l CROSS JOIN (VALUES ('src'),('dst')) v(side) LEFT JOIN candidates c USING(src,dst,side),bounds
GROUP BY l.src,l.dst,v.side,labels;
