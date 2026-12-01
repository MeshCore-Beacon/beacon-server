-- Copyright 2026 Beacon Contributors
-- SPDX-License-Identifier: AGPL-3.0-or-later

-- What a reading's sensor channels carried (humidity, pressure, gas, power monitors), decoded when it is stored.
-- NULL when it carried none, and on every reading stored before this.
ALTER TABLE repeater_readings ADD COLUMN IF NOT EXISTS sensors jsonb;
