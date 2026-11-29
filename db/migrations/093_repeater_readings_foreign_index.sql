-- Copyright 2026 Beacon Contributors
-- SPDX-License-Identifier: AGPL-3.0-or-later

-- Finds the foreign readings of one target by receive time, for the polling view and the request check. Partial,
-- so it stays empty on a server that stores none.
-- Its own file so CONCURRENTLY runs outside a transaction. The runner rebuilds it if a build was cut short.
CREATE INDEX CONCURRENTLY idx_repeater_readings_foreign_target ON repeater_readings USING btree (target_public_key, received_at DESC) INCLUDE (observer_public_key) WHERE foreign_source;
