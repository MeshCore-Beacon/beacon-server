-- Copyright 2026 Beacon Contributors
-- SPDX-License-Identifier: AGPL-3.0-or-later

-- Only the paths family needs a distinct branch sort.
CREATE TEMP TABLE sites ON COMMIT DROP AS
SELECT hash,site,count(*) n,count(ms) timed,sum(ms) ms,
 min(depth) FILTER(WHERE validity='valid') nearest,max(depth) FILTER(WHERE validity='valid') deepest,
 count(DISTINCT path) FILTER(WHERE validity='valid') diversity,
 count(*) FILTER(WHERE validity='valid' AND path IS NULL) null_paths,
 count(*) FILTER(WHERE validity='valid' AND octet_length(path)=0) empty_paths
FROM observations GROUP BY hash,site;
ANALYZE sites;
CREATE TEMP TABLE facts ON COMMIT DROP AS
SELECT c.*,g.n,g.timed,g.ms,g.deepest,g.diversity,g.null_paths,g.empty_paths FROM cohort c
LEFT JOIN (
 SELECT hash,sum(n) n,sum(timed) timed,sum(ms) ms,max(deepest) deepest,
 sum(diversity) FILTER(WHERE site<>'') diversity,sum(null_paths) null_paths,sum(empty_paths) empty_paths
 FROM sites GROUP BY hash
) g USING(hash);
ANALYZE facts;
