-- Copyright 2026 Beacon Contributors
-- SPDX-License-Identifier: AGPL-3.0-or-later

-- Earliest creation wins. Keep a single hash key through every site reduction.
CREATE TEMP TABLE cohort ON COMMIT DROP AS
SELECT DISTINCT ON(p.hash) p.t,p.hash,p.pt,p.rt,p.origin,p.hdr,p.payload,p.channel,p.decoded,p.rule,
 p.src,p.dst,p.subtype,p.tag,p.snapshot_last,p.snapshot_count
FROM advanced_packets p,bounds WHERE t>=lo-warm AND t<hi AND
 (job NOT IN ('direct','pairs','timing','candidates') OR pt=0) ORDER BY p.hash,p.t;
ANALYZE cohort;

-- Single-use families can project only the fields they need from this join.
CREATE TEMP VIEW bounded AS
SELECT o.heard,p.t,o.hash,coalesce(o.site,'') site,o.ms,o.rejected_airtime,o.validity,o.depth,o.width,o.path,p.pt,p.rt
FROM advanced_hearings o JOIN cohort p USING(hash),bounds
WHERE o.heard>=lo-warm AND o.heard<hi+tail AND o.t>=lo-warm AND o.t<hi;
