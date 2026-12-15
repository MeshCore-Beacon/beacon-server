-- Copyright 2026 Beacon Contributors
-- SPDX-License-Identifier: AGPL-3.0-or-later

CREATE TABLE IF NOT EXISTS advanced_installation (
 singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
 installation uuid NOT NULL DEFAULT gen_random_uuid(),
 secret uuid NOT NULL DEFAULT gen_random_uuid(),
 expired bigint NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS advanced_jobs (
 family text NOT NULL, finish timestamptz NOT NULL, source text NOT NULL,
 definition text NOT NULL, completed timestamptz NOT NULL DEFAULT now(),
 PRIMARY KEY(family,finish)
);
CREATE SEQUENCE IF NOT EXISTS advanced_cursor;
CREATE TABLE IF NOT EXISTS advanced_batches (
 family text NOT NULL, start_at timestamptz NOT NULL, finish timestamptz NOT NULL,
 basis text NOT NULL, region text NOT NULL, definition text NOT NULL,
 revision bigint NOT NULL DEFAULT 1, cursor_id bigint UNIQUE NOT NULL DEFAULT nextval('advanced_cursor'),
 checksum text NOT NULL, rows_n bigint NOT NULL,
 PRIMARY KEY(family,finish,basis,region)
);
CREATE TABLE IF NOT EXISTS advanced_pages (
 cursor_id bigint NOT NULL REFERENCES advanced_batches(cursor_id) ON DELETE CASCADE,
 page integer NOT NULL, data jsonb NOT NULL, PRIMARY KEY(cursor_id,page)
);
-- Short-lived inputs. Never join staging back to live packet history.
CREATE TABLE IF NOT EXISTS advanced_packets (
 t timestamptz NOT NULL, hash bytea NOT NULL, pt smallint, rt smallint, origin bytea, scope_id integer,
 hdr integer, payload integer, channel text, decoded boolean, rule text, src text, dst text, subtype text, tag text
);
CREATE INDEX IF NOT EXISTS advanced_packets_time ON advanced_packets USING brin(t);
CREATE TABLE IF NOT EXISTS advanced_hearings (
 heard timestamptz NOT NULL, t timestamptz NOT NULL, hash bytea NOT NULL, site text, ms double precision,
 validity text NOT NULL, depth smallint, width smallint, path bytea
);
CREATE INDEX IF NOT EXISTS advanced_hearings_time ON advanced_hearings USING brin(heard);
