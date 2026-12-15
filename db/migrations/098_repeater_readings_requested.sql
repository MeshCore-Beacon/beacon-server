-- Copyright 2026 Beacon Contributors
-- SPDX-License-Identifier: AGPL-3.0-or-later

-- Whether a signed reading says its target was polled on a request, not as the operator's own. NULL when the
-- reading does not say: unsigned, signed by firmware older than the flag, or stored before this.
ALTER TABLE repeater_readings ADD COLUMN IF NOT EXISTS requested boolean;
