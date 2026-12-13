-- Copyright 2026 Beacon Contributors
-- SPDX-License-Identifier: AGPL-3.0-or-later

-- Fingerprint the current rows once. Keep keys that disappeared so they
-- receive an empty replacement, including world on an empty first seal.
CREATE TEMP TABLE numbered ON COMMIT DROP AS
SELECT basis,region,data,row_number() OVER(PARTITION BY basis,region ORDER BY data::text COLLATE "C") seq FROM result;
ANALYZE numbered;

CREATE TEMP TABLE changed ON COMMIT DROP AS
WITH fingerprints AS (
 SELECT basis,region,count(*) rows_n,
 encode(sha256(convert_to(string_agg(encode(sha256(convert_to(data::text,'UTF8')),'hex'),'' ORDER BY seq),'UTF8')),'hex') checksum
 FROM numbered GROUP BY basis,region
), prior AS (
 SELECT b.basis,b.region,b.cursor_id,b.revision,b.definition,b.checksum,b.regional
 FROM advanced_batches b,bounds WHERE family=job AND finish=hi
 UNION ALL
 SELECT 'world','',NULL,NULL,NULL,NULL,NULL WHERE NOT EXISTS (
  SELECT FROM advanced_batches,bounds WHERE family=job AND finish=hi AND basis='world' AND region='')
)
SELECT basis,region,coalesce(f.rows_n,0) rows_n,
 coalesce(f.checksum,encode(sha256(''::bytea),'hex')) checksum,b.cursor_id old_id,coalesce(b.revision,0)+1 revision
FROM fingerprints f FULL JOIN prior b USING(basis,region),bounds
WHERE b.checksum IS DISTINCT FROM coalesce(f.checksum,encode(sha256(''::bytea),'hex')) OR b.definition IS DISTINCT FROM version
 OR (NOT b.regional AND job IN ('paths','load','geography','traffic','comparison','pairs','candidates'));
DELETE FROM advanced_batches b USING changed c WHERE b.cursor_id=c.old_id;
WITH published AS (
 INSERT INTO advanced_batches(family,start_at,finish,basis,region,definition,revision,checksum,rows_n,regional)
 SELECT job,lo,hi,basis,region,version,revision,checksum,rows_n,true FROM changed,bounds
 RETURNING cursor_id,basis,region
)
INSERT INTO advanced_pages
SELECT b.cursor_id,((seq-1)/200)::int,jsonb_agg(data ORDER BY seq)
FROM numbered JOIN published b USING(basis,region) GROUP BY 1,2;
INSERT INTO advanced_jobs(family,finish,source,definition)
SELECT job,hi,stamp,version FROM bounds
ON CONFLICT(family,finish) DO UPDATE SET source=excluded.source,definition=excluded.definition,completed=now();
