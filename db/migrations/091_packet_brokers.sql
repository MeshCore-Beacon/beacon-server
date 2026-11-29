-- Copyright 2026 Beacon Contributors
-- SPDX-License-Identifier: AGPL-3.0-or-later

-- The brokers each packet arrived through. Empty for packets stored before this column: which brokers delivered
-- them is not known. A constant default adds the column without rewriting the table.
ALTER TABLE packets ADD COLUMN IF NOT EXISTS brokers text[] NOT NULL DEFAULT '{}';
