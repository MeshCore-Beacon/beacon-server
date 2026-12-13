-- Copyright 2026 Beacon Contributors
-- SPDX-License-Identifier: AGPL-3.0-or-later

-- No origin assignment or path diversity is required for load, modes or comparison.
CREATE TEMP TABLE facts ON COMMIT DROP AS
SELECT c.*,g.n,g.timed,g.ms,g.last_seen FROM cohort c LEFT JOIN (
 SELECT hash,sum(n) n,sum(timed) timed,sum(ms) ms,max(last_seen) last_seen
 FROM sites GROUP BY hash
) g USING(hash);
ANALYZE facts;
