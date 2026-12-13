-- Copyright 2026 Beacon Contributors
-- SPDX-License-Identifier: AGPL-3.0-or-later

-- Revisions with a disappearing region need a visible empty replacement.
CREATE TEMP TABLE numbered ON COMMIT DROP AS
SELECT basis,region,data,row_number() OVER(PARTITION BY basis,region ORDER BY data::text COLLATE "C") seq FROM result;
CREATE TEMP TABLE changed ON COMMIT DROP AS
WITH keys AS (
 SELECT DISTINCT basis,region FROM numbered UNION SELECT 'world',''
 UNION SELECT basis,region FROM advanced_batches,bounds WHERE family=job AND finish=hi
), fingerprints AS (
 SELECT basis,region,count(data) rows_n,
 encode(sha256(convert_to(coalesce(string_agg(encode(sha256(convert_to(data::text,'UTF8')),'hex'),'' ORDER BY seq),''),'UTF8')),'hex') checksum
 FROM keys LEFT JOIN numbered USING(basis,region) GROUP BY basis,region
)
SELECT f.*,b.cursor_id old_id,coalesce(b.revision,0)+1 revision
FROM fingerprints f CROSS JOIN bounds LEFT JOIN advanced_batches b ON b.family=job AND b.finish=hi AND b.basis=f.basis AND b.region=f.region
WHERE b.checksum IS DISTINCT FROM f.checksum OR b.definition IS DISTINCT FROM version
 OR (NOT b.regional AND job IN ('paths','load','geography','traffic','comparison','pairs','candidates'));
DELETE FROM advanced_batches b USING changed c WHERE b.cursor_id=c.old_id;
INSERT INTO advanced_batches(family,start_at,finish,basis,region,definition,revision,checksum,rows_n,regional)
SELECT job,lo,hi,basis,region,version,revision,checksum,rows_n,true FROM changed,bounds;
INSERT INTO advanced_pages
SELECT b.cursor_id,((seq-1)/200)::int,jsonb_agg(data ORDER BY seq)
FROM numbered JOIN changed USING(basis,region) JOIN advanced_batches b USING(basis,region),bounds
WHERE b.family=job AND b.finish=hi GROUP BY 1,2;
INSERT INTO advanced_jobs(family,finish,source,definition)
SELECT job,hi,stamp,version FROM bounds
ON CONFLICT(family,finish) DO UPDATE SET source=excluded.source,definition=excluded.definition,completed=now();
