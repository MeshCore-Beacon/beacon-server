// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package advanced

import (
	"context"
	"crypto/sha256"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/MeshCore-Beacon/beacon-server/internal/config"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed *.sql
var statements embed.FS

type Engine struct {
	Pool                        *pgxpool.Pool
	Config                      config.Advanced
	Cadence, TelemetryRetention time.Duration
}

type family struct {
	Name    string `json:"family"`
	Hours   int    `json:"hours"`
	Tail    int    `json:"tail_minutes"`
	Warm    int    `json:"warmup_hours"`
	scripts []string
}

func (e Engine) families() []family {
	a := e.Config
	out := []family{{"capture", 1, 0, 0, []string{"capture"}}}
	if a.Packets {
		out[0].scripts = append(out[0].scripts, "stage")
		add := func(name string, h, tail, warm int, scripts ...string) {
			out = append(out, family{name, h, tail, warm, append([]string{"window"}, scripts...)})
		}
		add("geography", 24, 5, 0, "measurements", "site_counts", "assignment", "matrix", "geography")
		if a.Paths {
			add("paths", 24, 10, 0, "measurements", "path_counts", "path_samples", "paths", "relays", "amplification")
		}
		add("load", 48, 5, 0, "measurements", "site_counts", "totals", "matrix")
		if a.Requests {
			add("direct", 48, 0, 0, "request_input", "site_counts", "assignment", "direct")
			add("pairs", 65, 0, 0, "request_input", "site_counts", "assignment", "requests", "pairs")
			add("timing", 72, 0, 2, "request_input", "site_counts", "assignment", "requests")
		}
		if a.Comparisons {
			add("comparison", 48, 10, 0, "measurements", "site_counts", "totals", "samples", "traffic", "relays", "amplification", "discovery")
		}
		scripts := []string{"request_input", "site_counts", "assignment", "samples", "traffic"}
		if a.Requests {
			scripts = append(scripts, "requests")
		}
		add("traffic", 68, 0, 0, scripts...)
		add("modes", 69, 0, 0, "measurements", "site_counts", "totals", "matrix")
	}
	out = append(out, family{"adverts", 168, 0, 0, []string{"adverts"}})
	if a.Packets && a.Requests {
		out = append(out, family{"candidates", 65, 0, 0, []string{"window", "request_input", "site_counts", "assignment", "requests", "pairs", "candidates"}})
	}
	core := family{"core", 1, 0, 0, []string{"core"}}
	if a.Packets {
		core.scripts = append(core.scripts, "payload")
	} else {
		core.scripts = append(core.scripts, "counts")
	}
	return append(out, family{"telemetry", 1, 0, 1, []string{"telemetry"}}, core)
}
func (e Engine) version() string {
	a := e.Config
	b, _ := json.Marshal([]any{a.Packets, a.Paths, a.Requests, a.Comparisons, a.Rules, a.EstimateMS, a.Labels, e.Cadence})
	return fmt.Sprintf("1-%x", sha256.Sum256(b))[:26]
}

type job struct {
	family
	end    time.Time
	source string
}

func (e Engine) build(ctx context.Context, tx pgx.Tx, j job) error {
	a := e.Config
	rules, err := json.Marshal(append([]config.AdvancedRule{}, a.Rules...))
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `CREATE TEMP TABLE bounds ON COMMIT DROP AS SELECT
 $1::timestamptz lo,$2::timestamptz hi,$3::text job,$4::text version,$5::text stamp,
 $6::integer hours,$7::integer*interval '1 minute' tail,$8::integer*interval '1 hour' warm,
 $9::boolean keep_paths,$10::boolean req,$11::boolean compare,$12::boolean labels,
 $13::integer estimate,$14::jsonb rules,$15::float8 cadence`,
		j.end.Add(-time.Duration(j.Hours)*time.Hour), j.end, j.Name, e.version(), j.source, j.Hours, j.Tail, j.Warm,
		a.Paths || a.Comparisons, a.Requests, a.Comparisons, a.Labels, a.EstimateMS, rules, e.Cadence.Seconds())
	if err != nil {
		return err
	}
	for _, name := range append(append([]string{"setup"}, j.scripts...), "publish") {
		began := time.Now()
		if name == "relays" {
			err = reduceRelays(ctx, tx)
		} else {
			var s []byte
			s, err = statements.ReadFile(name + ".sql")
			if err == nil {
				_, err = tx.Exec(ctx, string(s))
			}
		}
		if j.Hours > 1 || err != nil {
			deadline, ok := ctx.Deadline()
			var remaining time.Duration
			if ok {
				remaining = deadline.Sub(began).Round(time.Millisecond)
			}
			slog.Info("advanced statistics stage", "family", j.Name, "end", j.end, "stage", name, "remaining_at_start", remaining, "elapsed", time.Since(began).Round(time.Millisecond), "failed", err != nil)
		}
		if err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
	}
	return nil
}

// A cancelled job loses its transaction. Record the retry separately so another
// worker or the next pass can process other windows under the same budget.
func (e Engine) deferJob(parent context.Context, j job) error {
	ctx, cancel := context.WithTimeout(parent, 5*time.Second)
	defer cancel()
	_, err := e.Pool.Exec(ctx, `INSERT INTO advanced_retries AS r(definition,family,finish,source,attempts,retry_at)
 VALUES($1,$2,$3,$4,1,now()+interval '2 minutes')
 ON CONFLICT(definition,family,finish) DO UPDATE SET
 source=excluded.source, attempts=CASE WHEN r.source=excluded.source THEN r.attempts+1 ELSE 1 END,
 retry_at=now()+interval '1 minute'*CASE WHEN r.source=excluded.source THEN least(60,2^least(6,r.attempts+1)) ELSE 2 END`,
		e.version(), j.Name, j.end, j.source)
	return err
}

func (e Engine) Pass(parent context.Context) error {
	ctx, cancel := context.WithTimeout(parent, e.Config.Budget)
	defer cancel()
	deadline, _ := ctx.Deadline()
	var failures error
	for i := -1; i < e.Config.Jobs; i++ {
		var more bool
		var attempted *job
		err := pgx.BeginTxFunc(ctx, e.Pool, pgx.TxOptions{IsoLevel: pgx.RepeatableRead}, func(tx pgx.Tx) error {
			var locked bool
			if err := tx.QueryRow(ctx, "select pg_try_advisory_xact_lock(25189, 8)").Scan(&locked); err != nil || !locked {
				return err
			}
			if _, err := tx.Exec(ctx, "SET LOCAL TIME ZONE 'UTC'; SET LOCAL jit=off; SET LOCAL max_parallel_workers_per_gather=0; SET LOCAL work_mem='32MB'"); err != nil {
				return err
			}
			if i < 0 {
				more = e.Config.Enabled
				return e.expire(ctx, tx)
			}
			if !e.Config.Enabled {
				return nil
			}
			j, err := e.next(ctx, tx)
			if err != nil || j == nil {
				return err
			}
			// Do not start a large daily query on the remainder of a busy pass.
			if i > 0 && j.Hours > 1 && time.Until(deadline) < e.Config.Budget*9/10 {
				return nil
			}
			more = true
			attempted = j
			if j.Name == "capture" && time.Since(j.end) > 24*time.Hour {
				slog.Warn("advanced statistics backlog", "family", j.Name, "end", j.end)
			}
			if err = e.build(ctx, tx, *j); err != nil {
				return err
			}
			_, err = tx.Exec(ctx, "DELETE FROM advanced_retries WHERE definition=$1 AND family=$2 AND finish=$3", e.version(), j.Name, j.end)
			return err
		})
		if err != nil {
			if attempted == nil || parent.Err() != nil {
				return errors.Join(failures, err)
			}
			failures = errors.Join(failures, fmt.Errorf("advanced %s ending %s: %w", attempted.Name, attempted.end, err))
			if retryErr := e.deferJob(parent, *attempted); retryErr != nil {
				return errors.Join(failures, retryErr)
			}
			if ctx.Err() != nil {
				return failures
			}
			continue
		}
		if !more {
			break
		}
	}
	return failures
}

func (e Engine) expire(ctx context.Context, tx pgx.Tx) error {
	if e.Config.Enabled {
		if _, err := tx.Exec(ctx, "INSERT INTO advanced_installation DEFAULT VALUES ON CONFLICT DO NOTHING"); err != nil {
			return err
		}
	}
	var now time.Time
	var swept *time.Time
	if err := tx.QueryRow(ctx, "SELECT now(),(SELECT swept_before FROM advanced_installation)").Scan(&now, &swept); err != nil {
		return err
	}
	cutoff := now.Add(-e.Config.Retention)
	if e.Config.Enabled {
		var lost int
		if err := tx.QueryRow(ctx, `WITH coverage AS (
 SELECT min(finish) first_end,max(finish) last_end,count(*) n
 FROM advanced_jobs WHERE family='capture' AND definition=$1 AND finish>$2
 )
 SELECT coalesce(extract(epoch FROM last_end-first_end)/3600+1-n,0)::integer FROM coverage`, e.version(), cutoff).Scan(&lost); err != nil {
			return err
		}
		if lost > 0 {
			slog.Warn("advanced statistics missing capture hours", "hours", lost)
		}
	}
	if _, err := tx.Exec(ctx, "DELETE FROM advanced_retries WHERE finish<=$1 OR definition<>$2", cutoff, e.version()); err != nil {
		return err
	}
	stage := now.Add(-e.Config.Staging).Truncate(time.Hour)
	if swept == nil || !swept.Equal(stage) {
		if err := sweepStaging(ctx, tx, stage); err != nil {
			return err
		}
	}
	_, err := tx.Exec(ctx, `WITH old AS (DELETE FROM advanced_batches WHERE cursor_id IN
 (SELECT cursor_id FROM advanced_batches WHERE finish<=$1 ORDER BY finish LIMIT 5000) RETURNING cursor_id),
 removed AS (DELETE FROM advanced_jobs WHERE finish<=$1)
 UPDATE advanced_installation SET expired=greatest(expired,(SELECT max(cursor_id) FROM old)) WHERE EXISTS(SELECT FROM old)`, cutoff)
	return err
}

func sweepStaging(ctx context.Context, tx pgx.Tx, stage time.Time) error {
	// An expanded horizon must never treat partially purged staging as intact.
	if _, err := tx.Exec(ctx, "UPDATE advanced_jobs SET source='' WHERE family='capture' AND finish<=$1 AND source<>''", stage); err != nil {
		return err
	}
	const hearingLimit, packetLimit = 1000000, 250000
	hearings, err := tx.Exec(ctx, "DELETE FROM advanced_hearings WHERE ctid IN (SELECT ctid FROM advanced_hearings WHERE heard<$1 LIMIT $2)", stage, hearingLimit)
	if err != nil {
		return err
	}
	packets, err := tx.Exec(ctx, "DELETE FROM advanced_packets WHERE ctid IN (SELECT ctid FROM advanced_packets WHERE t<$1 LIMIT $2)", stage, packetLimit)
	if err != nil {
		return err
	}
	// Hitting either limit leaves more work for the next pass.
	var completed *time.Time
	if hearings.RowsAffected() < hearingLimit && packets.RowsAffected() < packetLimit {
		completed = &stage
	}
	_, err = tx.Exec(ctx, "UPDATE advanced_installation SET swept_before=$1", completed)
	return err
}
