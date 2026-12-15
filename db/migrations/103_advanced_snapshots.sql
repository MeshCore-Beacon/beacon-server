-- Copyright 2026 Beacon Contributors
-- SPDX-License-Identifier: AGPL-3.0-or-later

-- Server counters have a different clock from the separately bounded hearing series.
ALTER TABLE advanced_packets ADD COLUMN IF NOT EXISTS snapshot_last timestamptz,
 ADD COLUMN IF NOT EXISTS snapshot_count bigint;
CREATE INDEX IF NOT EXISTS advanced_batches_finish ON advanced_batches(finish,cursor_id);
