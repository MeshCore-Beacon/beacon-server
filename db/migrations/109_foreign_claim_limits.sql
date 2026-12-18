-- Copyright 2026 Beacon Contributors
-- SPDX-License-Identifier: AGPL-3.0-or-later

-- As for local claims, NULL means the poller did not report the field.
ALTER TABLE polling_foreign_claims
    ADD COLUMN IF NOT EXISTS max_slots smallint,
    ADD COLUMN IF NOT EXISTS poll_interval integer;
