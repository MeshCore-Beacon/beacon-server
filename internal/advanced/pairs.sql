-- Copyright 2026 Beacon Contributors
-- SPDX-License-Identifier: AGPL-3.0-or-later

CREATE TEMP TABLE leaders ON COMMIT DROP AS
SELECT src,dst,sum(n) receptions FROM floods WHERE src IS NOT NULL AND dst IS NOT NULL
GROUP BY src,dst ORDER BY receptions DESC NULLS LAST,src,dst LIMIT 10;
CREATE TEMP TABLE distribution ON COMMIT DROP AS
SELECT src,dst,assigned,site,f.regions,count(*) packets,sum(s.n) receptions
FROM floods f JOIN leaders USING(src,dst) JOIN sites s USING(t,hash)
GROUP BY src,dst,assigned,site,f.regions;
INSERT INTO result SELECT 'assigned',coalesce(assigned,''),to_jsonb(d)-'assigned'||'{"metric":"pair_hearing"}'::jsonb FROM distribution d;

INSERT INTO result SELECT 'assigned',coalesce(assigned,''),jsonb_build_object(
 'metric','pair_reach','src',src,'dst',dst,'regions',regions,'packets',count(*),'receptions',sum(n))
 FROM floods JOIN leaders USING(src,dst) GROUP BY assigned,src,dst,regions;
