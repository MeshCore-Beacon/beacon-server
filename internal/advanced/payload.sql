-- Copyright 2026 Beacon Contributors
-- SPDX-License-Identifier: AGPL-3.0-or-later

-- Use a sealed hearing hour even after its staging rows have expired.
CREATE TEMP TABLE hourly_airtime (
 site text,pt integer,n bigint,timed bigint,ms double precision,rejected bigint,source text
) ON COMMIT DROP;
DO $$
DECLARE
 start_hour timestamptz := (SELECT lo FROM bounds);
BEGIN
 IF EXISTS (SELECT FROM advanced_jobs j JOIN analytics_rollup_hours h ON h.hour=j.finish-interval '1 hour',bounds
 WHERE j.definition=version AND j.family='capture' AND j.finish=hi AND j.completed>=h.rolled_at) THEN
  INSERT INTO hourly_airtime
  SELECT region,coalesce((r->>'pt')::int,-1),sum((r->>'receptions')::bigint),sum((r->>'timed')::bigint),
   sum((r->>'airtime_ms')::float8),sum((r->>'rejected_airtime')::bigint),'capture'
  FROM advanced_batches b JOIN advanced_pages USING(cursor_id) CROSS JOIN LATERAL jsonb_array_elements(data) r,bounds
  WHERE family='capture' AND finish=hi AND definition=version AND basis='hearing' AND r->>'metric'='activity'
  GROUP BY 1,2;
 ELSIF EXISTS (SELECT FROM analytics_raw_state WHERE raw_deleted_before IS NULL OR start_hour>raw_deleted_before+interval '30 minutes') THEN
  -- Raw retention can be longer than staging. Read just this intact hour once.
  INSERT INTO hourly_airtime
  SELECT upper(trim(iata)),coalesce(payload_type,-1),count(*),count(ms),sum(ms),count(airtime_ms)-count(ms),'raw'
  FROM (SELECT iata,payload_type,airtime_ms,
   CASE WHEN airtime_ms>=0 AND airtime_ms<'Infinity'::real THEN airtime_ms::float8 END ms
   FROM packet_observations WHERE heard_at>=start_hour AND heard_at<start_hour+interval '1 hour') o
  GROUP BY 1,2;
 END IF;
END $$;

WITH known AS (
 SELECT upper(trim(iata)) site,payload_type pt,count receptions
 FROM analytics_hourly_payload_breakdown,bounds WHERE hour=lo
), counts AS (
 SELECT * FROM known
 UNION ALL
 SELECT upper(trim(iata)),-1,observation_count-coalesce(k.n,0)
 FROM analytics_hourly_iata_observations a LEFT JOIN
 (SELECT site,sum(receptions) n FROM known GROUP BY site) k ON k.site=upper(trim(a.iata)),bounds
 WHERE hour=lo AND observation_count>coalesce(k.n,0)
)
INSERT INTO result
SELECT 'hearing',site,jsonb_build_object('metric','payload','pt',pt,'receptions',receptions,
 'timed',CASE WHEN n=receptions THEN timed END,'airtime_ms',CASE WHEN n=receptions THEN ms END,
 'rejected_airtime',CASE WHEN n=receptions THEN rejected END,
 'timing_source',CASE WHEN n<>receptions THEN 'mismatch' ELSE coalesce(source,'unavailable') END)
FROM counts c LEFT JOIN hourly_airtime h USING(site,pt);
