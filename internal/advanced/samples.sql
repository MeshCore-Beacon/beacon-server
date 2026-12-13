-- Copyright 2026 Beacon Contributors
-- SPDX-License-Identifier: AGPL-3.0-or-later

-- NULL is worldwide. The empty string remains a real, unknown hearing site.
CREATE TEMP VIEW samples AS
SELECT NULL::text site,t,hash,pt,rt,hdr,payload,rule,channel,decoded,subtype,tag,
 n,timed,ms,first_seen,last_seen,deepest
FROM facts
UNION ALL
SELECT site,t,hash,pt,rt,hdr,payload,rule,channel,decoded,subtype,tag,
 n,timed,ms,first_seen,last_seen,deepest
FROM sites JOIN cohort USING(t,hash);
