-- Copyright 2026 Beacon Contributors
-- SPDX-License-Identifier: AGPL-3.0-or-later

-- A packet belongs to its creation hour. Cut the observation tail at the window boundary.
CREATE TEMP TABLE cohort ON COMMIT DROP AS
SELECT DISTINCT ON(p.hash) p.* FROM advanced_packets p,bounds
WHERE t>=lo-warm AND t<hi AND
 (job NOT IN ('direct','pairs','timing','candidates') OR pt=0) AND (job<>'comparison' OR pt IN (5,11)) ORDER BY p.hash,p.t;
ANALYZE cohort;
CREATE TEMP TABLE observations ON COMMIT DROP AS
SELECT o.heard,p.t,o.hash,o.site,o.ms,o.validity,o.depth,o.width,o.path,p.pt,p.rt FROM advanced_hearings o JOIN cohort p USING(hash),bounds
WHERE o.heard>=lo-warm AND o.heard<hi+tail AND o.t>=lo-warm AND o.t<hi;
ANALYZE observations;
CREATE TEMP TABLE sites ON COMMIT DROP AS
SELECT t,hash,site,count(*) n,count(ms) timed,sum(ms) ms,
 min(depth) FILTER(WHERE validity='valid') nearest,max(depth) FILTER(WHERE validity='valid') deepest,
 min(heard) first_seen,max(heard) last_seen,
 count(DISTINCT path) FILTER(WHERE validity='valid') diversity,
 count(*) FILTER(WHERE validity='valid' AND path IS NULL) null_paths,
 count(*) FILTER(WHERE validity='valid' AND octet_length(path)=0) empty_paths
FROM observations GROUP BY t,hash,site;
ANALYZE sites;
CREATE TEMP TABLE facts ON COMMIT DROP AS
WITH grouped AS (
 SELECT t,hash,sum(n) n,sum(timed) timed,sum(ms) ms,min(first_seen) first_seen,max(last_seen) last_seen,
 count(*) FILTER(WHERE site<>'') regions,coalesce(sum(n) FILTER(WHERE site=''),0) unknown_n,
 min(nearest) FILTER(WHERE site<>'') nearest,max(deepest) deepest,
 sum(diversity) FILTER(WHERE site<>'') diversity,sum(null_paths) null_paths,sum(empty_paths) empty_paths,
 (array_agg(site ORDER BY nearest NULLS LAST,n DESC,site) FILTER(WHERE site<>''))[1] assigned,
 (array_agg(nearest ORDER BY nearest NULLS LAST) FILTER(WHERE site<>''))[2] runner_up
 FROM sites GROUP BY t,hash
)
SELECT c.*,g.n,g.timed,g.ms,g.first_seen,g.last_seen,g.regions,g.unknown_n,g.nearest,g.deepest,
 g.diversity,g.null_paths,g.empty_paths,g.assigned,
 CASE WHEN g.nearest IS NULL THEN 'missing' WHEN g.nearest=g.runner_up THEN 'tied'
 WHEN g.nearest>1 THEN 'deep' ELSE 'placed' END placement
FROM cohort c LEFT JOIN grouped g USING(t,hash);
ANALYZE facts;
