-- Copyright 2026 Beacon Contributors
-- SPDX-License-Identifier: AGPL-3.0-or-later

-- NULL is world. The empty string is a hearing with no known site.
CREATE TEMP VIEW samples AS
SELECT NULL::text site,hash,pt,rt,hdr,payload,rule,n,deepest FROM facts
UNION ALL
SELECT site,hash,pt,rt,hdr,payload,rule,n,deepest FROM sites JOIN cohort USING(hash);
