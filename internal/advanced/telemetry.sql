-- Copyright 2026 Beacon Contributors
-- SPDX-License-Identifier: AGPL-3.0-or-later

WITH samples AS (
 SELECT observer_id,status_site,reported_at,uptime_seconds,airtime_rx_secs,airtime_tx_secs,
 lag(reported_at) OVER w prev,lag(uptime_seconds) OVER w up,
 lag(airtime_rx_secs) OVER w rx,lag(airtime_tx_secs) OVER w tx
 FROM observer_telemetry,bounds WHERE reported_at>=lo-interval '1 hour' AND reported_at<hi
 WINDOW w AS (PARTITION BY observer_id ORDER BY reported_at)
), coverage AS (
 SELECT observer_id,count(*) samples,count(status_site) site_samples,
 CASE WHEN min(status_site)<>max(status_site) THEN 'moving' WHEN count(status_site)=count(*) THEN 'status_topic' ELSE 'unknown' END assignment,
 CASE WHEN min(status_site)=max(status_site) AND count(status_site)=count(*) THEN min(status_site) END site,count(uptime_seconds) uptime_n,count(airtime_rx_secs) rx_n,count(airtime_tx_secs) tx_n,
 count(*) FILTER(WHERE uptime_seconds<up OR airtime_rx_secs<rx OR airtime_tx_secs<tx) resets,
 max(extract(epoch FROM reported_at-prev)) max_gap_s,count(prev) intervals,
 count(DISTINCT floor(extract(epoch FROM reported_at-lo)/cadence)) slots
 FROM samples,bounds WHERE reported_at>=lo GROUP BY observer_id
), activity AS (
 SELECT DISTINCT observer_id FROM analytics_hourly_observer_identity,bounds WHERE hour=lo AND stamp<>'telemetry-only'
)
INSERT INTO result SELECT 'world','',jsonb_build_object('metric','coverage','observer',pg_temp.alias(observer_id::text),
 'site',site,'site_samples',coalesce(site_samples,0),'assignment',coalesce(assignment,'unknown'),
 'active',CASE WHEN stamp<>'telemetry-only' THEN a.observer_id IS NOT NULL END,'samples',coalesce(samples,0),'cadence_s',cadence,
 'missing_slots',ceil(3600.0/cadence)-coalesce(slots,0),'resets',resets,'max_gap_s',max_gap_s,
 'intervals',intervals,'uptime_n',uptime_n,'rx_n',rx_n,'tx_n',tx_n)
FROM coverage c FULL JOIN activity a USING(observer_id),bounds;
