-- Copyright 2026 Beacon Contributors
-- SPDX-License-Identifier: AGPL-3.0-or-later

INSERT INTO result
SELECT 'hearing',upper(trim(iata)),jsonb_build_object('metric','payload','pt',payload_type,'receptions',count)
FROM analytics_hourly_payload_breakdown,bounds WHERE hour=lo;
