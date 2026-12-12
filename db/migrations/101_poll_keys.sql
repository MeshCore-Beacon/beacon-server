-- Copyright 2026 Beacon Contributors
-- SPDX-License-Identifier: AGPL-3.0-or-later

-- The key an observer polls with. verified once a binding signed by both the observer's key and this key arrived;
-- until then it is only what the observer's signed readings name. as_of is the binding's or reading's own time.
CREATE TABLE IF NOT EXISTS observer_poll_keys (
    observer_public_key bytea PRIMARY KEY,
    poll_key bytea NOT NULL,
    verified boolean NOT NULL DEFAULT false,
    as_of timestamptz NOT NULL,
    received_at timestamptz NOT NULL
);

-- What a repeater's last answered login gave an observer's polling key, from the newest signed reading that said.
CREATE TABLE IF NOT EXISTS polling_access (
    observer_public_key bytea NOT NULL,
    target_public_key bytea NOT NULL,
    poll_key bytea NOT NULL,
    access text NOT NULL,
    key_mode text NOT NULL DEFAULT '',
    sampled_at timestamptz NOT NULL,
    PRIMARY KEY (observer_public_key, target_public_key)
);
