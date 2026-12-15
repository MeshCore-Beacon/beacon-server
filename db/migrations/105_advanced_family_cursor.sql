-- Copyright 2026 Beacon Contributors
-- SPDX-License-Identifier: AGPL-3.0-or-later

CREATE INDEX CONCURRENTLY advanced_batches_family_cursor ON advanced_batches(family,cursor_id);
