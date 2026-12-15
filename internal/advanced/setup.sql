-- Copyright 2026 Beacon Contributors
-- SPDX-License-Identifier: AGPL-3.0-or-later

ANALYZE bounds;
CREATE TEMP TABLE result(basis text NOT NULL, region text NOT NULL,data jsonb NOT NULL) ON COMMIT DROP;
CREATE OR REPLACE FUNCTION pg_temp.alias(value text) RETURNS text LANGUAGE sql STABLE STRICT AS $$
 SELECT encode(sha256(convert_to(secret::text||value,'UTF8')),'hex') FROM advanced_installation
$$;
