-- Copyright 2026 Beacon Contributors
-- SPDX-License-Identifier: AGPL-3.0-or-later

-- Depth and cost families reuse the bounded join. Keep branch bytes only for costs.
CREATE TEMP TABLE observations ON COMMIT DROP AS
SELECT hash,site,ms,validity,depth,width,pt,rt,
 CASE WHEN job='comparison' THEN heard END heard,
 CASE WHEN job='paths' OR (job='comparison' AND pt=5) THEN path END path,
 CASE WHEN job IN ('paths','comparison') THEN rejected_airtime END rejected_airtime
FROM bounded,bounds;
ANALYZE observations;
