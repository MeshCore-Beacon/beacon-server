-- Copyright 2026 Beacon Contributors
-- SPDX-License-Identifier: AGPL-3.0-or-later

-- When each broker last delivered a packet the observer received, and one that carried RSSI or SNR. Only the
-- first copy of a hearing is stored, so the stored rows cannot say which broker strips the signal fields.
ALTER TABLE observer_brokers
  ADD COLUMN IF NOT EXISTS last_rx_at timestamptz,
  ADD COLUMN IF NOT EXISTS last_signal_at timestamptz;
