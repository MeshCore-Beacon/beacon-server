-- Copyright 2026 Beacon Contributors
-- SPDX-License-Identifier: AGPL-3.0-or-later

-- Rank only for origin geography and assigned requests. The empty site remains unassigned.
CREATE TEMP TABLE facts ON COMMIT DROP AS
WITH grouped AS (
 SELECT hash,sum(n) n,sum(timed) timed,sum(ms) ms,max(last_seen) last_seen,
 count(*) FILTER(WHERE site<>'') regions,coalesce(sum(n) FILTER(WHERE site=''),0) unknown_n,
 min(nearest) FILTER(WHERE site<>'') nearest,
 (array_agg(site ORDER BY nearest NULLS LAST,n DESC,site) FILTER(WHERE site<>''))[1] assigned,
 (array_agg(nearest ORDER BY nearest NULLS LAST) FILTER(WHERE site<>''))[2] runner_up
 FROM sites GROUP BY hash
)
SELECT c.*,g.n,g.timed,g.ms,g.last_seen,g.regions,g.unknown_n,g.nearest,g.assigned,
 CASE WHEN g.nearest IS NULL THEN 'missing' WHEN g.nearest=g.runner_up THEN 'tied'
 WHEN g.nearest>1 THEN 'deep' ELSE 'placed' END placement
FROM cohort c LEFT JOIN grouped g USING(hash);
ANALYZE facts;
