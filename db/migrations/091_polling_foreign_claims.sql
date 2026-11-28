-- Copyright 2026 Beacon Contributors
-- SPDX-License-Identifier: AGPL-3.0-or-later

-- A claim can reach a Beacon the observer does not follow (another instance on the same broker, or a forwarding
-- broker). poll_host is the host of the claim's poll_url, '' when its firmware sends none. is_foreign marks a claim
-- from an observer that follows another server: it ranks behind every other claim and is never handed a request.
ALTER TABLE polling_claims ADD COLUMN IF NOT EXISTS poll_host text NOT NULL DEFAULT '';
ALTER TABLE polling_claims ADD COLUMN IF NOT EXISTS is_foreign boolean NOT NULL DEFAULT false;

-- When each observer last asked this server for its policy or owners answer.
CREATE TABLE IF NOT EXISTS polling_asks (
    observer_public_key bytea PRIMARY KEY CHECK (octet_length(observer_public_key) = 32),
    asked_at timestamp with time zone NOT NULL
);

-- Observers that already claim count as having just asked, so none drops behind on upgrade.
INSERT INTO polling_asks (observer_public_key, asked_at)
SELECT observer_public_key, now() FROM polling_claims
ON CONFLICT (observer_public_key) DO NOTHING;
