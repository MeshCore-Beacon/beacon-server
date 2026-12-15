-- Copyright 2026 Beacon Contributors
-- SPDX-License-Identifier: AGPL-3.0-or-later

-- Retries are private work state. Failed attempts must not alter sealed revisions.
CREATE TABLE IF NOT EXISTS advanced_retries (
 definition text NOT NULL, family text NOT NULL, finish timestamptz NOT NULL,
 source text NOT NULL, attempts integer NOT NULL, retry_at timestamptz NOT NULL,
 PRIMARY KEY(definition,family,finish)
);

-- Remember only a complete sweep within a staging hour.
ALTER TABLE advanced_installation ADD COLUMN IF NOT EXISTS swept_before timestamptz;
