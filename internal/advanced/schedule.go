// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package advanced

import (
	"context"
	"crypto/sha256"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// A core re-roll can change classifier membership without changing core counts.
func (e Engine) next(ctx context.Context, tx pgx.Tx) (*job, error) {
	var now time.Time
	var raw *time.Time
	err := tx.QueryRow(ctx, `SELECT now(),raw_deleted_before FROM analytics_raw_state`).Scan(&now, &raw)
	if err != nil {
		return nil, err
	}
	now = now.UTC()
	cutoff := now.Add(-e.Config.Retention)
	stage := now.Add(-e.Config.Staging).Truncate(time.Hour)
	rows, err := tx.Query(ctx, `SELECT hour,rolled_at FROM analytics_rollup_hours h
 WHERE hour>=$1 AND hour<=now()-interval '95 minutes' AND status='complete' AND rolled_at IS NOT NULL
 AND NOT EXISTS(SELECT 1 FROM analytics_dirty_hours d WHERE d.hour=h.hour) ORDER BY hour`, cutoff.Add(-169*time.Hour))
	if err != nil {
		return nil, err
	}
	hours := map[time.Time]string{}
	var ends []time.Time
	for rows.Next() {
		var h, r time.Time
		if err = rows.Scan(&h, &r); err != nil {
			rows.Close()
			return nil, err
		}
		h = h.UTC()
		hours[h] = r.UTC().Format(time.RFC3339Nano)
		if h.Add(time.Hour).After(cutoff) {
			ends = append(ends, h.Add(time.Hour))
		}
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	type key struct {
		name string
		end  time.Time
	}
	done := map[key]string{}
	rows, err = tx.Query(ctx, "SELECT family,finish,source FROM advanced_jobs WHERE definition=$1 AND finish>$2", e.version(), cutoff)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var k key
		var v string
		if err = rows.Scan(&k.name, &k.end, &v); err != nil {
			rows.Close()
			return nil, err
		}
		k.end = k.end.UTC()
		done[k] = v
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	blocked := map[key]string{}
	retryRows, err := tx.Query(ctx, "SELECT family,finish,source FROM advanced_retries WHERE definition=$1 AND retry_at>now()", e.version())
	if err != nil {
		return nil, err
	}
	for retryRows.Next() {
		var k key
		var stamp string
		if err := retryRows.Scan(&k.name, &k.end, &stamp); err != nil {
			retryRows.Close()
			return nil, err
		}
		k.end = k.end.UTC()
		blocked[k] = stamp
	}
	if err := retryRows.Err(); err != nil {
		return nil, err
	}
	// A late family in the list can need older staging than the first one.
	var pending *job
	var oldest time.Time
families:
	for _, f := range e.families() {
		if f.Hours == 1 && pending != nil {
			return pending, nil
		}
		var firstSample *time.Time
		candidates := ends
		if f.Name == "telemetry" {
			candidates = nil
			for h := cutoff.Truncate(time.Hour); !h.After(now.Add(-95 * time.Minute)); h = h.Add(time.Hour) {
				candidates = append(candidates, h.Add(time.Hour))
			}
		}
		for _, end := range candidates {
			start := end.Add(-time.Duration(f.Hours) * time.Hour)
			stamp := hours[start]
			switch f.Name {
			case "capture":
				if start.Before(stage) || (raw != nil && !start.After(raw.Add(30*time.Minute))) {
					continue
				}
			case "telemetry":
				if stamp == "" {
					stamp = "telemetry-only"
				}
				if done[key{f.Name, end}] == stamp || (e.TelemetryRetention > 0 && start.Before(now.Add(-e.TelemetryRetention))) {
					continue
				}
				if firstSample == nil {
					// An earlier sample proves that collection had started. Most passes stop at the first row.
					if err = tx.QueryRow(ctx, `SELECT CASE WHEN EXISTS(SELECT FROM observer_telemetry WHERE reported_at<=$1)
 THEN $1::timestamptz ELSE (SELECT min(reported_at) FROM observer_telemetry) END`, start).Scan(&firstSample); err != nil {
						return nil, err
					}
					if firstSample == nil {
						continue families
					}
				}
				if start.Before(*firstSample) {
					continue
				}
			case "core":
				if e.Config.Packets {
					_, captured := done[key{"capture", end}]
					// Leave the old count-only archive alone if no timing source remains.
					if !captured && raw != nil && !start.After(raw.Add(30*time.Minute)) && done[key{f.Name, end}] == stamp {
						continue
					}
					stamp = "payload-1:" + stamp
				}
			default:
				if end.Hour() != 0 {
					continue
				}
				first := start.Add(-time.Duration(f.Warm) * time.Hour)
				last := end
				if f.Tail > 0 {
					last = last.Add(time.Hour)
				}
				if f.Name != "adverts" && first.Before(stage) {
					continue
				}
				hash := sha256.New()
				// Rebuild additive dimensions only where staging is still intact.
				switch f.Name {
				case "paths", "geography", "load", "comparison", "traffic", "pairs", "candidates":
					hash.Write([]byte("regional-1"))
				}
				valid := true
				if f.Name == "candidates" {
					first = end.Add(-168 * time.Hour)
				}
				for h := first; h.Before(last); h = h.Add(time.Hour) {
					s := hours[h]
					if s == "" {
						valid = false
						break
					}
					if f.Name != "adverts" && !h.Before(start.Add(-time.Duration(f.Warm)*time.Hour)) && done[key{"capture", h.Add(time.Hour)}] != s {
						valid = false
						break
					}
					hash.Write([]byte(s))
				}
				if !valid {
					continue
				}
				stamp = fmt.Sprintf("%x", hash.Sum(nil))
			}
			k := key{f.Name, end}
			if done[k] == stamp || blocked[k] == stamp {
				continue
			}
			candidate := &job{f, end, stamp}
			if f.Hours == 1 {
				return candidate, nil
			}
			// Adverts use core only. Candidates need 168h of core but just 65h of staging.
			input := start.Add(-time.Duration(f.Warm) * time.Hour)
			if pending == nil || (f.Name != "adverts" && (pending.Name == "adverts" || input.Before(oldest))) {
				pending, oldest = candidate, input
			}
			break
		}
	}
	return pending, nil
}
