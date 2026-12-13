// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package advanced

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

func TestFailureDoesNotBlockIndependentWindows(t *testing.T) {
	f := regional(t)
	f.Config.Staging = 120 * time.Hour
	f.Config.Jobs = 12
	f.exec(`INSERT INTO analytics_rollup_hours(hour,status,rolled_at)
 SELECT h,'complete',date_trunc('second',now()) FROM generate_series($1::timestamptz-interval '48 hours',$1::timestamptz,interval '1 hour') h;
 UPDATE analytics_raw_state SET raw_deleted_before=$1;
 INSERT INTO advanced_jobs(family,finish,definition,source)
 SELECT 'capture',hour+interval '1 hour',$2,to_char(rolled_at,'YYYY-MM-DD"T"HH24:MI:SS"Z"')
 FROM analytics_rollup_hours;
 INSERT INTO advanced_batches(family,start_at,finish,basis,region,definition,checksum,rows_n)
 VALUES('paths',$1::timestamptz-interval '48 hours',$1::timestamptz-interval '24 hours','world','',$2,'previous',0);
 CREATE FUNCTION reject_window() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN
 IF NEW.family='paths' AND NEW.finish=(SELECT max(hour)-interval '24 hours' FROM analytics_rollup_hours)
 THEN RAISE EXCEPTION 'fixture publication failed'; END IF;
 RETURN NEW;
 END $$;
 CREATE TRIGGER reject_window BEFORE INSERT ON advanced_jobs FOR EACH ROW EXECUTE FUNCTION reject_window();`, f.end, f.version())
	if err := f.Pass(t.Context()); err == nil {
		t.Fatal("missing failure")
	}
	f.check(
		`(SELECT count(*) FROM advanced_jobs WHERE family IN ('load','comparison'))=2`,
		`(SELECT count(*) FROM advanced_jobs WHERE family='paths')=1`,
		`EXISTS(SELECT FROM advanced_batches WHERE family='paths' AND checksum='previous' AND revision=1 AND NOT regional)`,
		`(SELECT count(*) FROM advanced_jobs WHERE family='capture' AND source<>'')=49`)
	f.exec("DROP TRIGGER reject_window ON advanced_jobs")
	if err := f.Pass(t.Context()); err != nil {
		t.Fatal(err)
	}
	f.check(`EXISTS(SELECT FROM advanced_batches WHERE checksum='previous')`, `EXISTS(SELECT FROM advanced_jobs WHERE family='core')`)
	f.exec("UPDATE advanced_retries SET retry_at=now()-interval '1 minute'")
	if err := f.Pass(t.Context()); err != nil {
		t.Fatal(err)
	}
	f.check(`NOT EXISTS(SELECT FROM advanced_batches WHERE checksum='previous')`, `NOT EXISTS(SELECT FROM advanced_retries)`, `(SELECT count(*) FROM advanced_jobs WHERE family='paths')=2`)
}

func TestTimeoutYieldsNextPass(t *testing.T) {
	f := regional(t)
	f.Config.Budget = time.Second
	f.Config.Jobs = 1
	f.exec(`INSERT INTO analytics_rollup_hours(hour,status,rolled_at) VALUES ($1::timestamptz-interval '1 hour','complete',now());
 CREATE FUNCTION stall_capture() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN IF NEW.family='capture' THEN PERFORM pg_sleep(5); END IF; RETURN NEW; END $$;
 CREATE TRIGGER stall_capture BEFORE INSERT ON advanced_jobs FOR EACH ROW EXECUTE FUNCTION stall_capture();`, f.end)
	if err := f.Pass(t.Context()); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("timeout: %v", err)
	}
	f.check(`NOT EXISTS(SELECT FROM advanced_batches)`)
	if err := f.Pass(t.Context()); err != nil {
		t.Fatal(err)
	}
	f.check(`EXISTS(SELECT FROM advanced_jobs WHERE family='core')`, `NOT EXISTS(SELECT FROM advanced_jobs WHERE family='capture')`)
}

func TestRegionalRelayBoundaries(t *testing.T) {
	f := regional(t)
	f.exec(metricsView+`
 INSERT INTO advanced_packets(t,hash,pt,rt,hdr,payload,rule)
 SELECT $1::timestamptz-interval '1 hour',decode('00','hex'),5,1,1,108,'sample';
 INSERT INTO advanced_hearings(heard,t,hash,site,ms,validity,depth,width,path,rejected_airtime)
 SELECT t,t,hash,'AAA',100,'valid',2,1,decode('0102','hex'),false
 FROM advanced_packets CROSS JOIN generate_series(1,35000);
 INSERT INTO advanced_hearings(heard,t,hash,site,ms,validity,depth,width,path,rejected_airtime)
 SELECT t,t,hash,site,ms,validity,depth,width,decode(path,'hex'),rejected
 FROM advanced_packets CROSS JOIN (VALUES
 ('AAA',NULL,'valid',2,1,'0203',true),
 ('AAA',NULL,'valid',1,2,'0001',false),
 ('BBB',200,'valid',2,3,'000001000001',NULL),
 ('BBB',300,'valid',0,1,NULL,false),
 ('BBB',100,'bytes',1,1,NULL,false),
 ('',400,'valid',2,1,'0304',false)
 ) x(site,ms,validity,depth,width,path,rejected);`, f.end)
	f.run("paths")
	f.run("comparison")
	f.check(
		`(SELECT count(*) FROM metrics WHERE metric='cost_quality' AND region='AAA' AND v @> '{"receptions":35002,"timed":35000,"rejected_airtime":1,"repeated":false}')=2`,
		`(SELECT count(*) FROM metrics WHERE metric='cost_quality' AND region='BBB' AND v @> '{"receptions":2,"invalid_receptions":1,"timed":2,"rejected_airtime":null,"repeated":true}')=2`,
		`(SELECT count(*) FROM metrics WHERE metric='relays' AND basis='world' AND v @> '{"relays":6,"packets":1}')=2`,
		`(SELECT count(*) FROM metrics WHERE metric='relays' AND basis='hearing' AND region='' AND v @> '{"relays":2,"seconds":1.2}')=2`,
		`EXISTS(SELECT FROM metrics WHERE metric='cost' AND region='AAA' AND v @> '{"level":15,"transmissions":5,"seconds_p90":0.5}')`,
		`EXISTS(SELECT FROM metrics WHERE metric='classified_cost' AND region='BBB' AND v @> '{"all_routes":1,"transmissions":2,"seconds_p50":0.5}')`)
}

// The timing lookback expires two hours before the oldest geography input.
func TestPreferExpiringStaging(t *testing.T) {
	f := regional(t)
	f.Config.Staging = 120 * time.Hour
	f.Config.Jobs = 1
	f.exec(`INSERT INTO analytics_rollup_hours(hour,status,rolled_at)
 SELECT h,'complete',date_trunc('second',now()) FROM generate_series($1::timestamptz-interval '74 hours',$1::timestamptz,interval '1 hour') h;
 UPDATE analytics_raw_state SET raw_deleted_before=$1;
 INSERT INTO advanced_jobs(family,finish,definition,source)
 SELECT 'capture',hour+interval '1 hour',$2,to_char(rolled_at,'YYYY-MM-DD"T"HH24:MI:SS"Z"')
 FROM analytics_rollup_hours;`, f.end, f.version())
	if err := f.Pass(t.Context()); err != nil {
		t.Fatal(err)
	}
	f.check(`EXISTS (SELECT FROM advanced_jobs WHERE family='timing')`, `NOT EXISTS (SELECT FROM advanced_jobs WHERE family='geography')`)
}

// While a failed attempt cools down, a changed input must be processed immediately.
func TestRetryAfterCorrection(t *testing.T) {
	f := regional(t)
	f.Config.Jobs = 1
	f.exec(`INSERT INTO analytics_rollup_hours(hour,status,rolled_at) VALUES($1::timestamptz-interval '1 hour','complete',now());
 INSERT INTO advanced_retries VALUES($2,'capture',$1,'before correction',3,now()+interval '1 hour')`, f.end, f.version())
	j := job{family: family{Name: "capture"}, end: f.end, source: "before correction"}
	if err := f.deferJob(t.Context(), j); err != nil {
		t.Fatal(err)
	}
	f.check(`EXISTS(SELECT FROM advanced_retries WHERE attempts=4 AND retry_at-now() BETWEEN interval '15 minutes' AND interval '16 minutes')`)
	if err := f.Pass(t.Context()); err != nil {
		t.Fatal(err)
	}
	f.check(`EXISTS(SELECT FROM advanced_jobs WHERE family='capture')`, `NOT EXISTS(SELECT FROM advanced_retries)`)
}

// With a global hop expansion these 32K hearings exceed the spill cap before
// producing any measurements. Bound temporary disk, not wall time on CI.
func TestDistinctBranchesBoundSpill(t *testing.T) {
	f := regional(t)
	ctx := t.Context()
	var canLimit bool
	if err := f.Pool.QueryRow(ctx, "SELECT has_parameter_privilege('temp_file_limit','SET')").Scan(&canLimit); err != nil {
		t.Fatal(err)
	}
	if !canLimit {
		t.Skip("temporary file limit requires SET privilege")
	}
	f.exec(metricsView+`
 INSERT INTO advanced_packets(t,hash,pt,rt,hdr,payload,rule)
 SELECT $1::timestamptz-interval '1 hour',decode(md5(i::text),'hex'),5,1,1,108,'sample'
 FROM generate_series(1,4096)i;
 INSERT INTO advanced_hearings(heard,t,hash,site,ms,validity,depth,width,path,rejected_airtime)
 SELECT t,t,hash,CASE WHEN i<5 THEN 'AAA' ELSE 'BBB' END,100,'valid',32,1,
 hash||decode(md5(i::text),'hex'),false FROM advanced_packets CROSS JOIN generate_series(1,8)i;`, f.end)
	for _, family := range f.families() {
		if family.Name != "paths" && family.Name != "comparison" {
			continue
		}
		err := pgx.BeginFunc(ctx, f.Pool, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, "SET LOCAL temp_file_limit='32MB'; SET LOCAL work_mem='8MB'; SET LOCAL jit=off; SET LOCAL max_parallel_workers_per_gather=0"); err != nil {
				return err
			}
			return f.build(ctx, tx, job{family, f.end, "fixture"})
		})
		if err != nil {
			t.Fatalf("%s: %v", family.Name, err)
		}
	}
	f.check(`(SELECT sum((v->>'packets')::int) FROM metrics WHERE family='paths' AND basis='world' AND metric='relays')=4096`,
		`(SELECT sum((v->>'receptions')::int) FROM metrics WHERE family='comparison' AND basis='hearing' AND metric='cost_quality')=32768`)
}

func TestSkipCompletedStagingSweep(t *testing.T) {
	f := regional(t)
	f.Config.Enabled = false
	f.Config.Staging = 96 * time.Hour
	f.exec(`CREATE TABLE sweeps (n int);
 CREATE FUNCTION note_sweep() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN INSERT INTO sweeps VALUES(1); RETURN NULL; END $$;
 CREATE TRIGGER note_sweep AFTER DELETE ON advanced_packets FOR EACH STATEMENT EXECUTE FUNCTION note_sweep();
 INSERT INTO advanced_packets(t,hash)
 SELECT now()-interval '100 hours',int4send(i) FROM generate_series(1,250001)i;
 INSERT INTO advanced_packets(t,hash) VALUES(now()-interval '90 hours','');`)
	pass := func() {
		t.Helper()
		if err := f.Pass(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	pass()
	f.check(`(SELECT count(*) FROM advanced_packets)=2`)
	// Both sweeps see the same hour even when the clock crosses an hour boundary.
	if err := pgx.BeginFunc(t.Context(), f.Pool, func(tx pgx.Tx) error {
		if err := f.expire(t.Context(), tx); err != nil {
			return err
		}
		return f.expire(t.Context(), tx)
	}); err != nil {
		t.Fatal(err)
	}
	f.check(`(SELECT count(*) FROM advanced_packets)=1`, `(SELECT count(*) FROM sweeps)=2`)
	f.Config.Staging = 120 * time.Hour
	pass()
	f.exec(`INSERT INTO advanced_packets(t,hash) VALUES(now()-interval '110 hours','')`)
	f.Config.Staging = 96 * time.Hour
	pass()
	f.check(`(SELECT count(*) FROM advanced_packets)=1`)
	f.Config.Staging = 80 * time.Hour
	pass()
	f.check(`NOT EXISTS (SELECT FROM advanced_packets)`)
}
