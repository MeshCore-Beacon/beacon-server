-- Copyright 2026 Beacon Contributors
-- SPDX-License-Identifier: AGPL-3.0-or-later

-- Only opt-in workers store the topic of the sampled status.
ALTER TABLE observer_telemetry ADD COLUMN IF NOT EXISTS status_site text;
-- Null on staging captured before the missing/rejected distinction.
ALTER TABLE advanced_hearings ADD COLUMN IF NOT EXISTS rejected_airtime boolean;
-- Older sealed windows may have outlived the inputs needed for regional rows.
ALTER TABLE advanced_batches ADD COLUMN IF NOT EXISTS regional boolean NOT NULL DEFAULT false;
