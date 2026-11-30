-- Copyright 2026 Beacon Contributors
-- SPDX-License-Identifier: AGPL-3.0-or-later

-- A rule kind for a repeater whose readings stopped arriving.
ALTER TABLE user_alert_rules DROP CONSTRAINT IF EXISTS user_alert_rules_kind_check;
ALTER TABLE user_alert_rules ADD CONSTRAINT user_alert_rules_kind_check
    CHECK (kind IN ('gone_quiet', 'back_online', 'telemetry_stopped', 'battery_low', 'battery_falling', 'rebooted',
                    'temperature', 'noise_high', 'clock', 'observer_offline'));
