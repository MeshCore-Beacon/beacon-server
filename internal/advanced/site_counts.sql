-- Copyright 2026 Beacon Contributors
-- SPDX-License-Identifier: AGPL-3.0-or-later

CREATE TEMP TABLE sites ON COMMIT DROP AS
SELECT hash,site,count(*) n,count(ms) timed,sum(ms) ms,
 min(depth) FILTER(WHERE validity='valid') nearest,max(heard) last_seen
FROM observations GROUP BY hash,site;
ANALYZE sites;
