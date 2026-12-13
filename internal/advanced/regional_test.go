// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package advanced

import (
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

type regionFixture struct {
	Engine
	t   *testing.T
	end time.Time
}

func regional(t *testing.T) regionFixture {
	f := regionFixture{fixture(t), t, time.Now().UTC().Add(-2 * time.Hour).Truncate(24 * time.Hour)}
	f.exec("INSERT INTO advanced_installation DEFAULT VALUES")
	return f
}
func (f regionFixture) exec(sql string, args ...any) {
	f.t.Helper()
	if _, err := f.Pool.Exec(f.t.Context(), sql, append([]any{pgx.QueryExecModeSimpleProtocol}, args...)...); err != nil {
		f.t.Fatal(err)
	}
}
func (f regionFixture) run(name string) {
	f.t.Helper()
	for _, family := range f.families() {
		if family.Name != name {
			continue
		}
		if err := pgx.BeginFunc(f.t.Context(), f.Pool, func(tx pgx.Tx) error {
			return f.build(f.t.Context(), tx, job{family, f.end, "test"})
		}); err != nil {
			f.t.Fatalf("%s: %v", name, err)
		}
		return
	}
	f.t.Fatalf("family %s disabled", name)
}

func (f regionFixture) check(checks ...string) {
	f.t.Helper()
	for _, q := range checks {
		var ok bool
		if err := f.Pool.QueryRow(f.t.Context(), "SELECT coalesce(("+q+"),false)").Scan(&ok); err != nil || !ok {
			f.t.Errorf("%s: %v", q, err)
		}
	}
}

const metricsView = `CREATE VIEW metrics AS
 SELECT family,basis,region,revision,cursor_id,v,v->>'metric' metric
 FROM advanced_batches JOIN advanced_pages USING(cursor_id),jsonb_array_elements(data) v;`

func TestRegionalCostsAndCohorts(t *testing.T) {
	f := regional(t)
	f.exec(metricsView+`
 INSERT INTO channels(id,channel_hash,key_fingerprint) VALUES(1,decode('81','hex'),'a'),(2,decode('81','hex'),'b');
 INSERT INTO advanced_packets(t,hash,pt,rt,hdr,payload,channel,decoded,rule,subtype,tag)
 SELECT $1::timestamptz-interval '1 hour',decode(id,'hex'),pt,rt,header,len,ch,rule IS NOT NULL,rule,subtype,tag
 FROM (VALUES
 ('01',5,1,1,120,'81','sample',NULL,NULL),('02',4,1,1,99,NULL,NULL,NULL,NULL),
 ('03',4,0,5,110,NULL,NULL,NULL,NULL),('04',2,1,1,100,NULL,NULL,NULL,NULL),
 ('05',0,0,1,40,NULL,NULL,NULL,NULL),('06',5,1,1,120,'81',NULL,NULL,NULL),
 ('07',5,1,1,130,NULL,NULL,NULL,NULL),('08',1,1,3,40,NULL,NULL,NULL,NULL),
 ('09',2,1,1,80,NULL,NULL,NULL,NULL),('10',11,2,1,12,NULL,NULL,'DISCOVER_REQ','a'),
 ('11',11,2,1,12,NULL,NULL,'DISCOVER_REQ','a'),('12',11,2,1,12,NULL,NULL,'DISCOVER_RESP','a'),
 ('13',11,2,1,12,NULL,NULL,'DISCOVER_RESP','b'),('14',11,2,1,12,NULL,NULL,'DISCOVER_REQ','c'),
 ('15',11,2,1,12,NULL,NULL,'DISCOVER_RESP','d'),('16',11,2,1,12,NULL,NULL,'DISCOVER_REQ',NULL)
 ) x(id,pt,rt,header,len,ch,rule,subtype,tag);
 INSERT INTO advanced_hearings
 SELECT CASE WHEN shift IS NULL THEN t ELSE $1::timestamptz+shift*interval '1 minute' END,t,hash,site,ms,
 CASE WHEN path='bad' THEN 'bytes' ELSE 'valid' END, CASE WHEN path='bad' THEN 1 ELSE length(path)/2 END,1,
 CASE WHEN path<>'bad' THEN decode(path,'hex') END,rejected
 FROM advanced_packets JOIN (VALUES
 ('01','AAA',100,'0102',NULL,false),('01','AAA',200,'0203',NULL,false),('01','BBB',300,'0304',NULL,false),
 ('01','AAA',NULL,'0102',NULL,true),('01','BBB',500,'0405',6,false),('01','CCC',200,'0304',10,false),
 ('02','AAA',100,'',NULL,false),('03','AAA',200,repeat('ff',63),NULL,false),('03','BBB',200,'aa',NULL,false),
 ('04','AAA',500,'bad',NULL,false),('05','AAA',NULL,'01',NULL,false),('06','CCC',50,'',-61,false),
 ('07','',25,'',NULL,false),('08','BBB',100,'',NULL,false),
 ('10','AAA',100,'',NULL,false),('10','BBB',200,'',NULL,false),('11','AAA',100,'',NULL,false),
 ('12','AAA',200,'',NULL,false),('13','AAA',300,'',NULL,false),('14','AAA',100,'',NULL,false),
 ('15','AAA',NULL,'',NULL,false),('16','AAA',80,'',NULL,false)
 ) h(id,site,ms,path,shift,rejected) ON hash=decode(id,'hex');`, f.end)
	for _, s := range []string{"paths", "geography", "load", "traffic", "comparison"} {
		f.run(s)
	}
	f.check(
		`EXISTS(SELECT FROM metrics WHERE family='paths' AND region='AAA' AND metric='cost' AND v @> '{"pt":5,"level":0,"packets":1,"timed":2,"receptions":3,"transmissions":4,"seconds_p50":0.6,"seconds_p90":0.6,"band":"1-2"}')`,
		`EXISTS(SELECT FROM metrics WHERE family='paths' AND basis='world' AND metric='relays' AND v @> '{"rule":"sample","relays":5,"packets":1}')`,
		`EXISTS(SELECT FROM metrics WHERE family='paths' AND region='AAA' AND metric='cost_quality' AND v @> '{"pt":5,"rejected_airtime":1,"rejected_packets":0}')`,
		`(SELECT sum((v->>'rejected_packets')::int) FROM metrics WHERE family='paths' AND region='AAA' AND metric='cost_quality')=3`,
		`EXISTS(SELECT FROM metrics WHERE family='paths' AND region='AAA' AND metric='cost_quality' AND v @> '{"pt":2,"invalid_receptions":1,"no_path":true}')`,
		`EXISTS(SELECT FROM metrics WHERE region='AAA' AND metric='advert_reach' AND v @> '{"bytes":116,"hops":63,"short_advert":false}')`,
		`EXISTS(SELECT FROM metrics WHERE region='BBB' AND metric='advert_reach' AND v @> '{"bytes":116,"hops":1}')`,
		`EXISTS(SELECT FROM metrics WHERE region='AAA' AND metric='size' AND v @> '{"bytes":101,"short_advert":true}')`,
		`EXISTS(SELECT FROM metrics WHERE region='BBB' AND metric='size' AND v @> '{"anomalies":1,"bytes":44}')`,
		`EXISTS(SELECT FROM metrics WHERE family='traffic' AND metric='span' AND region='CCC' AND v @> '{"bin":0,"negative":1,"singletons":1}')`,
		`EXISTS(SELECT FROM metrics WHERE family='traffic' AND metric='span' AND basis='world' AND v @> '{"bin":null,"missing_joins":1}')`,
		`EXISTS(SELECT FROM metrics WHERE family='traffic' AND metric='channel' AND basis='hearing' AND region='' AND v @> '{"channel":null,"receptions":1}')`,
		`EXISTS(SELECT FROM metrics WHERE family='traffic' AND metric='channel' AND region='BBB' AND v @> '{"rule":"sample","receptions":1,"known_channels":2,"hash_collision":true}')`,
		`EXISTS(SELECT FROM metrics WHERE family='comparison' AND metric='comparison_load' AND region='BBB' AND v @> '{"pt":5,"receptions":2,"airtime_ms":800}')`,
		`EXISTS(SELECT FROM metrics WHERE family='comparison' AND metric='span' AND region='AAA' AND v @> '{"pt":0}')`,
		`EXISTS(SELECT FROM metrics WHERE metric='cohort_depth' AND family='geography' AND region='AAA' AND v @> '{"pt":2,"validity":"bytes","hash_bytes":null}')`,
		`EXISTS(SELECT FROM metrics WHERE metric='cohort_depth' AND family='load' AND region='BBB' AND v @> '{"pt":5,"hops":2,"hash_bytes":1,"receptions":1,"airtime_ms":300}')`,
		`EXISTS(SELECT FROM metrics WHERE metric='classified_cost' AND region='BBB' AND v @> '{"rule":"sample","all_routes":1,"transmissions":4,"timed":2,"seconds":1.6}')`,
		`EXISTS(SELECT FROM metrics WHERE metric='control' AND region='AAA' AND v @> '{"missing_tag":1,"subtype":"DISCOVER_REQ"}')`,
		`EXISTS(SELECT FROM metrics WHERE metric='discovery' AND region='AAA' AND v @> '{"level":3,"estimate_ms":0,"tags":4,"timed_tags":3,"request_only_tags":1,"response_only_tags":2,"inferred_requests":0,"transmissions":5}')`,
		`EXISTS(SELECT FROM metrics WHERE metric='discovery' AND region='AAA' AND v @> '{"level":3,"estimate_ms":210,"tags":3,"inferred_requests":1,"transmissions":6}')`,
		`EXISTS(SELECT FROM metrics WHERE metric='discovery' AND region='AAA' AND v @> '{"level":0,"estimate_ms":0,"collision":true,"tags":1}')`,
		`EXISTS(SELECT FROM metrics WHERE metric='discovery' AND region='BBB' AND v @> '{"level":0,"estimate_ms":0,"request_only":true,"collision":false}')`,
		`NOT EXISTS(SELECT FROM metrics WHERE v ? 'tag' OR v ? 'hash' OR v ? 'path')`,
	)
	for _, metric := range []string{"cohort_depth", "matrix", "channel", "comparison_load", "control"} {
		f.check(fmt.Sprintf(`NOT EXISTS (SELECT FROM metrics WHERE metric='%s'
   GROUP BY family,v->>'pt',v->>'rt',v->>'validity',v->>'channel',v->>'subtype'
   HAVING sum(CASE WHEN basis='world' THEN 1 ELSE -1 END * coalesce((v->>'receptions')::bigint,0))<>0
   OR sum(CASE WHEN basis='world' THEN 1 ELSE -1 END * coalesce((v->>'timed')::bigint,0))<>0
   OR sum(CASE WHEN basis='world' THEN 1 ELSE -1 END * coalesce((v->>'airtime_ms')::numeric,0))<>0)`, metric))
	}
}

func TestLocalLeadersAndPrefixes(t *testing.T) {
	f := regional(t)
	f.exec(metricsView+`
 INSERT INTO advanced_packets(t,hash,pt,rt,src,dst)
 SELECT $1::timestamptz-interval '1 hour',decode(md5(i::text),'hex'),0,1,lpad(to_hex(i),2,'0'),'ff' FROM generate_series(1,11)i;
 INSERT INTO advanced_hearings(heard,t,hash,site,validity,depth,width)
 SELECT t,t,hash,CASE WHEN src='0b' THEN 'CCC' ELSE 'AAA' END,'valid',0,1 FROM advanced_packets
 UNION ALL SELECT t,t,hash,'BBB','valid',1,1 FROM advanced_packets WHERE src<>'0b';
 INSERT INTO analytics_hourly_advert_hearings(hour,iata,origin_pubkey,observations,last_heard)
 SELECT $1::timestamptz-interval '167 hours',site,decode('0b'||lpad(i::text,62,'0'),'hex'),2,$1
 FROM (VALUES('CCC',1),('CCC',2),('AAA',3)) x(site,i);`, f.end)
	for _, name := range []string{"pairs", "candidates", "traffic", "timing"} {
		f.run(name)
	}
	f.check(
		`EXISTS(SELECT FROM metrics WHERE region='CCC' AND metric='pair_hearing' AND family='pairs' AND v @> '{"site":"CCC","src":"0b","local_rank":1,"world_rank":null,"packets":1}')`,
		`EXISTS(SELECT FROM metrics WHERE region='CCC' AND metric='pair_reach' AND family='pairs' AND v @> '{"regions":1,"packets":1}')`,
		`(SELECT sum((v->>'packets')::int) FROM metrics WHERE family='pairs' AND metric='pair_reach')=11`,
		`EXISTS(SELECT FROM metrics WHERE region='CCC' AND metric='candidates' AND v @> '{"side":"src","eligible_pairs":1,"matches":2,"hearing_sites":["CCC"],"labels":null}')`,
		`EXISTS(SELECT FROM metrics WHERE region='CCC' AND metric='candidates' AND v @> '{"side":"dst","matches":0}')`,
		`(SELECT count(*) FROM metrics WHERE basis='world' AND metric='candidates')=20`,
		`EXISTS(SELECT FROM metrics WHERE region='AAA' AND metric='prefix_multiplicity' AND v @> '{"side":"src","matches":0,"pairs":10,"eligible_pairs":10}')`,
		`EXISTS(SELECT FROM metrics WHERE region='CCC' AND metric='prefix_multiplicity' AND v @> '{"side":"src","matches":2,"pairs":1,"eligible_pairs":1,"hearing_sites":["CCC"]}')`,
		`NOT EXISTS(SELECT FROM metrics WHERE basis='world' AND metric='candidates' AND v->>'src'='0b')`,
		`EXISTS(SELECT FROM metrics WHERE family='traffic' AND region='AAA' AND metric='pair' AND v @> '{"receptions":2}')`,
		`EXISTS(SELECT FROM metrics WHERE family='timing' AND region='CCC' AND metric='timing' AND v @> '{"status":"censored"}')`)
}

func TestHistoricalPayloadAndStatusEvidence(t *testing.T) {
	f := regional(t)
	f.exec(metricsView+`
 INSERT INTO analytics_rollup_hours(hour,status,rolled_at) VALUES($1::timestamptz-interval '1 hour','complete',now());
 INSERT INTO iata_codes(iata,display_name) VALUES ('AAA','A'),('BBB','B');
 INSERT INTO observers(id,public_key) SELECT md5(i::text)::uuid,decode(md5(i::text),'hex') FROM generate_series(1,5)i;
 INSERT INTO packets(packet_hash,payload_type,payload_version,route_type,raw_payload,raw_header,first_heard_at,last_heard_at)
 SELECT decode(md5(i::text),'hex'),5,0,1,'abcd','a',$1::timestamptz-interval '30 minutes',$1 FROM generate_series(1,3)i;
 INSERT INTO packet_observations(packet_hash,observer_id,iata,heard_at,path_length_byte,hash_size,hop_count,payload_type,airtime_ms)
 SELECT decode(md5(i::text),'hex'),md5('1')::uuid,site,$1::timestamptz-interval '30 minutes',0,1,0,pt,ms
 FROM (VALUES(1,'AAA',5,100),(2,'BBB',5,NULL),(3,'AAA',5,-1)) x(i,site,pt,ms);
 INSERT INTO analytics_hourly_iata_observations(hour,iata,observation_count)
 SELECT $1::timestamptz-interval '1 hour',iata,count(*) FROM packet_observations GROUP BY iata;
 INSERT INTO analytics_hourly_payload_breakdown(hour,iata,payload_type,count)
 SELECT $1::timestamptz-interval '1 hour',iata,payload_type,count(*) FROM packet_observations GROUP BY iata,payload_type;
 INSERT INTO observer_telemetry(observer_id,reported_at,status_site)
 SELECT md5(i::text)::uuid,$1::timestamptz-minutes*interval '1 minute',site FROM (VALUES
 (2,5,'AAA'),(2,65,'BBB'),(3,5,'BBB'),(3,20,'AAA'),(4,10,NULL),(5,10,NULL),(5,25,'BBB')
 ) x(i,minutes,site);`, f.end)
	f.run("telemetry")
	f.run("core")
	f.check(
		`EXISTS(SELECT FROM metrics WHERE metric='coverage' AND v @> '{"site":"AAA","assignment":"status_topic","samples":1,"active":false}')`,
		`EXISTS(SELECT FROM metrics WHERE metric='coverage' AND v @> '{"site":null,"assignment":"moving","site_samples":2}')`,
		`(SELECT count(*) FROM metrics WHERE metric='coverage' AND v @> '{"site":null,"assignment":"unknown"}')=2`,
		`EXISTS(SELECT FROM metrics WHERE metric='payload' AND region='AAA' AND v @> '{"receptions":2,"timed":1,"airtime_ms":100,"rejected_airtime":1,"timing_source":"raw"}')`)
	f.run("capture")
	f.exec(`UPDATE analytics_raw_state SET raw_deleted_before=$1; DELETE FROM packet_observations; DELETE FROM advanced_hearings;`, f.end)
	f.run("core")
	f.check(
		`(SELECT count(DISTINCT v->>'observer') FROM metrics WHERE metric='activity')=1`,
		`(SELECT count(DISTINCT region) FROM metrics WHERE metric='activity')=2`,
		`EXISTS(SELECT FROM metrics WHERE metric='payload' AND region='AAA' AND v @> '{"receptions":2,"timed":1,"airtime_ms":100,"rejected_airtime":1,"timing_source":"capture"}')`,
		`EXISTS(SELECT FROM metrics WHERE metric='payload' AND region='BBB' AND v @> '{"receptions":1,"timed":0,"airtime_ms":null,"timing_source":"capture"}')`)
	f.exec(`DELETE FROM advanced_jobs WHERE family='capture';
 UPDATE analytics_hourly_iata_observations SET observation_count=3 WHERE iata='AAA'`)
	f.run("core")
	f.check(`EXISTS(SELECT FROM metrics WHERE metric='payload' AND region='AAA' AND v @> '{"pt":-1,"receptions":1,"timed":null,"airtime_ms":null,"timing_source":"unavailable"}')`)
}

// Capture starts 86 hours before the first midnight with enough input for all five long families.
func TestFirstEligibleMidnight(t *testing.T) {
	f := regional(t)
	f.Config.Staging = 120 * time.Hour
	f.Config.Jobs = 16
	f.exec(`INSERT INTO analytics_rollup_hours(hour,status,rolled_at)
 SELECT h,'complete',date_trunc('second',now()) FROM generate_series($1::timestamptz-interval '168 hours',$1::timestamptz,interval '1 hour') h;
 UPDATE analytics_raw_state SET raw_deleted_before=$1;
 INSERT INTO advanced_jobs(family,finish,definition,source)
 SELECT 'capture',hour+interval '1 hour',$2,to_char(rolled_at,'YYYY-MM-DD"T"HH24:MI:SS"Z"')
 FROM analytics_rollup_hours WHERE hour>=$1::timestamptz-interval '86 hours';
 INSERT INTO analytics_dirty_hours(hour) VALUES ($1::timestamptz-interval '74 hours'),($1::timestamptz-interval '168 hours'),($1)`, f.end, f.version())
	pass := func() {
		t.Helper()
		if err := f.Pass(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	pass()
	f.check(
		`NOT EXISTS(SELECT FROM advanced_jobs WHERE family IN ('timing','candidates'))`,
		`(SELECT count(*) FROM advanced_jobs WHERE family IN ('traffic','pairs','modes'))=3`,
		`(SELECT count(*) FROM advanced_jobs WHERE family IN ('comparison','load'))=2`,
		`(SELECT count(*) FROM advanced_batches WHERE family='traffic' AND basis='world' AND rows_n=0)=1`)
	f.exec("DELETE FROM analytics_dirty_hours")
	f.exec("DELETE FROM analytics_rollup_hours WHERE hour=$1::timestamptz-interval '74 hours'", f.end)
	pass()
	f.check(`NOT EXISTS (SELECT FROM advanced_jobs WHERE family IN ('timing','candidates'))`,
		`(SELECT count(*) FROM advanced_jobs WHERE family IN ('load','comparison'))=4`)
	f.exec(`INSERT INTO analytics_rollup_hours(hour,status,rolled_at)
 SELECT finish-interval '1 hour','complete',source::timestamptz FROM advanced_jobs WHERE family='capture' AND finish=$1::timestamptz-interval '73 hours'`, f.end)
	pass()
	f.check(`(SELECT count(*) FROM advanced_jobs WHERE family IN ('pairs','candidates','timing','traffic','modes'))=5`)
	for _, name := range []string{"pairs", "candidates", "timing", "traffic", "modes"} {
		var end time.Time
		if err := f.Pool.QueryRow(t.Context(), "SELECT min(finish) FROM advanced_jobs WHERE family=$1", name).Scan(&end); err != nil || !end.Equal(f.end) {
			t.Fatalf("%s: %v %v", name, end, err)
		}
	}
}

func TestRegionalUpgrade(t *testing.T) {
	f := regional(t)
	const prior = "1-f7a3406065201ef97a12dbac"
	if f.version() != prior {
		t.Fatalf("changed definition: %s", f.version())
	}
	f.exec(`INSERT INTO analytics_rollup_hours(hour,status,rolled_at)
 SELECT h,'complete',date_trunc('second',now()) FROM generate_series($1::timestamptz-interval '24 hours',$1::timestamptz,interval '1 hour') h;
 UPDATE analytics_raw_state SET raw_deleted_before=$1;
 INSERT INTO advanced_jobs(family,finish,definition,source)
 SELECT 'capture',hour+interval '1 hour',$2,to_char(rolled_at,'YYYY-MM-DD"T"HH24:MI:SS"Z"')
 FROM analytics_rollup_hours WHERE hour<$1;
 INSERT INTO advanced_jobs(family,finish,definition,source) VALUES('paths',$1,$2,'old');
 INSERT INTO advanced_batches(family,start_at,finish,basis,region,definition,checksum,rows_n)
 VALUES('paths',$1::timestamptz-interval '24 hours',$1,'world','',$2,encode(sha256(''::bytea),'hex'),0)`, f.end, prior)
	pass := func() {
		t.Helper()
		if err := f.Pass(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	pass()
	f.check(`EXISTS(SELECT FROM advanced_batches WHERE family='paths' AND NOT regional AND revision=1)`)
	f.exec(`INSERT INTO advanced_jobs(family,finish,definition,source)
 SELECT 'capture',hour+interval '1 hour',$2,to_char(rolled_at,'YYYY-MM-DD"T"HH24:MI:SS"Z"')
 FROM analytics_rollup_hours WHERE hour=$1`, f.end, prior)
	pass()
	pass()
	f.check(`EXISTS(SELECT FROM advanced_batches WHERE family='paths' AND regional AND revision=2 AND rows_n=0)`)
}
