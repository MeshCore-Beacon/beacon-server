-- Copyright 2026 Beacon Contributors
-- SPDX-License-Identifier: AGPL-3.0-or-later

-- Earlier-direct matching also needs non-flood requests.
CREATE TEMP VIEW observations AS
SELECT hash,site,ms,validity,depth,heard FROM bounded,bounds
WHERE job IN ('traffic','direct') OR rt IN (0,1);
