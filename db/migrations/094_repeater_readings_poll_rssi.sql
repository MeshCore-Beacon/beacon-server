-- Signal strength of the repeater's reply at the observer, and whether the observer signed the reading.
ALTER TABLE repeater_readings ADD COLUMN IF NOT EXISTS poll_rssi smallint;
ALTER TABLE repeater_readings ADD COLUMN IF NOT EXISTS signed boolean NOT NULL DEFAULT false;
