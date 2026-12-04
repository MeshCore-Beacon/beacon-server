-- Copyright 2026 Beacon Contributors
-- SPDX-License-Identifier: AGPL-3.0-or-later

-- Node reach looks up the observations whose path starts with a repeater's hash. The hour comes
-- first so new rows land on the newest pages, and the many reports that share an hour and a first
-- hop are stored once with a list of rows.
CREATE INDEX CONCURRENTLY idx_observations_first_hop ON packet_observations
  (date_bin('1 hour', heard_at, TIMESTAMPTZ '2000-01-01 00:00:00+00'), substring(path_bytes from 1 for hash_size))
  WHERE hop_count >= 1 AND path_bytes IS NOT NULL AND payload_type IS DISTINCT FROM 9;
