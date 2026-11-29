-- Copyright 2026 Beacon Contributors
-- SPDX-License-Identifier: AGPL-3.0-or-later

-- Finds the foreign readings of one observer by receive time, for the local poller flag on nodes and its poller
-- view. Partial, so it stays empty on a server that stores none.
-- Its own file so CONCURRENTLY runs outside a transaction. The runner rebuilds it if a build was cut short.
CREATE INDEX CONCURRENTLY idx_repeater_readings_foreign_observer ON repeater_readings USING btree (observer_public_key, received_at DESC) WHERE foreign_source;
