-- Copyright 2026 Beacon Contributors
-- SPDX-License-Identifier: AGPL-3.0-or-later

-- A pair can lead in several assignments without ranking worldwide.
CREATE TEMP TABLE leaders ON COMMIT DROP AS
WITH eligible AS (
 SELECT assigned,src,dst,sum(n) receptions
 FROM floods WHERE src IS NOT NULL AND dst IS NOT NULL
 GROUP BY src,dst,GROUPING SETS ((assigned),())
 HAVING grouping(assigned)=1 OR assigned IS NOT NULL
), ranked AS (
 SELECT *,row_number() OVER(PARTITION BY assigned ORDER BY receptions DESC NULLS LAST,src,dst) position,
 count(*) OVER(PARTITION BY assigned) eligible_pairs FROM eligible
)
SELECT * FROM ranked WHERE position<=10;
ANALYZE leaders;

-- Publish a single distribution when the same pair qualifies both ways.
CREATE TEMP TABLE selected ON COMMIT DROP AS
SELECT f.t,f.hash,f.src,f.dst,f.assigned,f.regions,f.n,w.position world_rank,l.position local_rank
FROM floods f LEFT JOIN leaders w ON w.assigned IS NULL AND w.src=f.src AND w.dst=f.dst
LEFT JOIN leaders l ON l.assigned=f.assigned AND l.src=f.src AND l.dst=f.dst
WHERE w.position IS NOT NULL OR l.position IS NOT NULL;
ANALYZE selected;
CREATE TEMP TABLE distribution ON COMMIT DROP AS
SELECT src,dst,assigned,site,f.regions,world_rank,local_rank,count(*) packets,sum(s.n) receptions
FROM selected f JOIN sites s USING(hash)
GROUP BY src,dst,assigned,site,f.regions,world_rank,local_rank;
ANALYZE distribution;
INSERT INTO result SELECT 'assigned',coalesce(assigned,''),to_jsonb(d)-'assigned'||'{"metric":"pair_hearing"}'::jsonb FROM distribution d;
INSERT INTO result SELECT 'assigned',coalesce(assigned,''),to_jsonb(r)-'assigned' FROM (
 SELECT 'pair_reach' metric,assigned,src,dst,regions,world_rank,local_rank,count(*) packets,sum(n) receptions
 FROM selected GROUP BY assigned,src,dst,regions,world_rank,local_rank
) r;
