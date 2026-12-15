-- Copyright 2026 Beacon Contributors
-- SPDX-License-Identifier: AGPL-3.0-or-later

-- Share the site join between channel, span and control measurements.
CREATE TEMP TABLE samples ON COMMIT DROP AS
SELECT NULL::text site,t,hash,pt,rt,hdr,payload,rule,channel,decoded,subtype,tag,n,timed,ms,last_seen
FROM facts
UNION ALL
SELECT site,t,hash,pt,rt,hdr,payload,rule,channel,decoded,subtype,tag,n,timed,ms,last_seen
FROM sites JOIN cohort USING(hash);
ANALYZE samples;
