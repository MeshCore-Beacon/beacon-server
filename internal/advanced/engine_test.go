// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package advanced

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/MeshCore-Beacon/beacon-server/db"
	"github.com/MeshCore-Beacon/beacon-server/internal/config"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func fixture(t testing.TB) Engine {
	t.Helper()
	dsn := os.Getenv("BEACON_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("no database")
	}
	ctx := context.Background()
	c, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	schema := fmt.Sprintf("advanced_test_%d", time.Now().UnixNano())
	c.ConnConfig.RuntimeParams["search_path"] = schema
	c.ConnConfig.RuntimeParams["timezone"] = "UTC"
	p, err := pgxpool.NewWithConfig(ctx, c)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = p.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, err := p.Exec(ctx, "DROP SCHEMA "+schema+" CASCADE")
		p.Close()
		if err != nil {
			t.Error(err)
		}
	})
	if err = db.RunMigrations(ctx, p); err != nil {
		t.Fatal(err)
	}
	a := config.Advanced{Enabled: true, Packets: true, Paths: true, Requests: true, Comparisons: true, EstimateMS: 210}
	if err = a.Validate(); err != nil {
		t.Fatal(err)
	}
	return Engine{p, a, 15 * time.Minute, 30 * 24 * time.Hour}
}

func TestIntegrationAdvanced(t *testing.T) {
	e := fixture(t)
	ctx := context.Background()
	end := time.Now().UTC().Truncate(24 * time.Hour).Add(-24 * time.Hour)
	e.Config.Rules = []config.AdvancedRule{{ID: "sample", Channel: 7, Prefix: "meter%"}}
	_, err := e.Pool.Exec(ctx, `INSERT INTO advanced_installation DEFAULT VALUES;
 INSERT INTO iata_codes(iata,display_name) VALUES('AAA','A'),('BBB','B');
 INSERT INTO observers(id,public_key) SELECT md5(i::text)::uuid,decode(md5(i::text),'hex') FROM generate_series(1,6)i;
 INSERT INTO packets(packet_hash,payload_type,payload_version,route_type,raw_payload,raw_header,parsed_payload,first_heard_at,last_heard_at)
 SELECT decode(md5(i::text),'hex'),CASE WHEN i=4 THEN 11 WHEN i=5 THEN 5 ELSE 0 END,0,CASE WHEN i IN (3,4) THEN 2 ELSE 1 END,
 ''::bytea,'a'::bytea,CASE WHEN i=4 THEN '{"type":"DISCOVER_RESP","tag":"abcd"}'::jsonb ELSE '{"sourceHash":"01","destinationHash":"02"}'::jsonb END,
 $1::timestamptz-interval '1 hour'+(CASE WHEN i=3 THEN 2 ELSE i END)*interval '1 minute',$1 FROM generate_series(1,5)i;
 INSERT INTO channels(id,channel_hash) VALUES(7,'q');
 INSERT INTO channel_messages(channel_id,packet_hash,content,sent_at)
 SELECT 7,packet_hash,'meter%private',$1 FROM packets WHERE payload_type=5;
 INSERT INTO analytics_hourly_advert_hearings(hour,iata,origin_pubkey,observations,last_heard,name,node_type)
 SELECT $1::timestamptz-interval '1 hour','AAA',decode('01'||lpad(i::text,62,'0'),'hex'),i,$1,'Private',1 FROM generate_series(1,2)i;
 INSERT INTO analytics_hourly_observer_identity(hour,iata,observer_id,observation_count)
 SELECT $1::timestamptz-interval '1 hour','AAA',md5('2')::uuid,1;
 INSERT INTO packet_observations(packet_hash,observer_id,iata,heard_at,path_length_byte,hash_size,hop_count,path_bytes,airtime_ms)
 SELECT packet_hash,md5(i::text)::uuid,CASE WHEN i=1 OR (i=2 AND payload_type=11) THEN 'AAA' ELSE 'BBB' END,
 CASE WHEN i=4 THEN $1::timestamptz+interval '6 minutes' ELSE first_heard_at END,
 CASE WHEN i=3 THEN 63 ELSE i-1 END,1,CASE WHEN i=3 THEN 63 ELSE i-1 END,
 CASE WHEN i=3 THEN repeat('a',63)::bytea WHEN i=4 THEN ''::bytea ELSE repeat('a',i-1)::bytea END,
 CASE WHEN i<>2 THEN 100 END FROM packets CROSS JOIN generate_series(1,4)i;
 INSERT INTO observer_telemetry(observer_id,reported_at,uptime_seconds)
 SELECT md5('1')::uuid,$1::timestamptz-i*interval '15 minutes',i FROM generate_series(1,2)i;`, pgx.QueryExecModeSimpleProtocol, end)
	if err != nil {
		t.Fatal(err)
	}
	run := func(f family, finish time.Time) {
		t.Helper()
		err := pgx.BeginFunc(ctx, e.Pool, func(tx pgx.Tx) error { return e.build(ctx, tx, job{f, finish, "test"}) })
		if err != nil {
			t.Fatalf("%s: %+v", f.Name, err)
		}
	}
	for _, f := range e.families() {
		run(f, end)
		if f.Name == "capture" {
			run(f, end.Add(time.Hour))
			run(f, end)
		}
	}
	var ok bool
	err = e.Pool.QueryRow(ctx, `SELECT sum((v->>'packets')::bigint)=(SELECT count(*) FROM packets)
 AND sum((v->>'receptions')::bigint)=(SELECT count(*) FROM packet_observations WHERE heard_at<$1::timestamptz+interval '5 minutes')
 FROM advanced_batches JOIN advanced_pages USING(cursor_id),jsonb_array_elements(data) v
 WHERE family='load' AND basis='world' AND v->>'metric'='matrix'`, end).Scan(&ok)
	if err != nil || !ok {
		t.Fatalf("load mismatch %v", err)
	}
	_, err = e.Pool.Exec(ctx, `CREATE VIEW exported AS SELECT family,basis,region,finish,v,v->>'metric' metric
 FROM advanced_batches JOIN advanced_pages USING(cursor_id),jsonb_array_elements(data) v`)
	if err != nil {
		t.Fatal(err)
	}
	checks := []string{
		`(SELECT sum((v->>'receptions')::int) FROM exported WHERE metric='activity')=(SELECT count(*) FROM packet_observations)`,
		`(SELECT count(DISTINCT v->>'observer') FROM exported WHERE metric='activity')=(SELECT count(DISTINCT observer_id) FROM packet_observations)`,
		`(SELECT count(DISTINCT (region,v->>'observer')) FROM exported WHERE metric='activity')=(SELECT count(DISTINCT (iata,observer_id)) FROM packet_observations)`,
		`(SELECT sum((v->>'samples')::int) FROM exported WHERE metric='coverage')=(SELECT count(*) FROM observer_telemetry)`,
		`(SELECT sum((v->>'packets')::int) FROM exported WHERE metric='size' AND basis='world')=(SELECT count(*) FROM packets)`,
		`(SELECT sum((v->>'packets')::int) FROM exported WHERE metric='pair' AND family='pairs' AND basis='world')=(SELECT count(*) FROM packets WHERE payload_type=0 AND route_type IN (0,1))`,
		`(SELECT sum((v->>'airtime_ms')::numeric) FROM exported WHERE metric='control' AND basis='world')=(SELECT sum(airtime_ms::numeric) FROM packet_observations JOIN packets USING(packet_hash) WHERE packets.payload_type=11 AND route_type=2)`,
		`(SELECT sum((v->>'receptions')::int) FROM exported WHERE metric='matrix' AND family='modes' AND basis='world')=(SELECT count(*) FROM packet_observations WHERE hop_count<>3)`,
		`(SELECT sum((v->>'packets')::int) FROM exported WHERE metric='span' AND family='traffic' AND basis='world')=(SELECT count(*) FROM packets WHERE route_type IN (0,1))`,
		`abs((SELECT sum((v->>'seconds')::numeric) FROM exported WHERE metric='cost' AND basis='world' AND v->>'level'='15')-
 (SELECT sum(sec) FROM (SELECT (1+count(DISTINCT substring(path_bytes FROM i+1 FOR 1)))*avg(airtime_ms::numeric)/1000 sec
 FROM packets JOIN packet_observations USING(packet_hash) LEFT JOIN LATERAL generate_series(0,hop_count-1)i ON true
 WHERE route_type=1 AND octet_length(path_bytes)=hop_count GROUP BY packet_hash) r))<1e-12`,
		`NOT EXISTS(SELECT FROM exported WHERE v::text ILIKE '%private%' OR v::text LIKE '%meter%')`,
		`(SELECT count(*) FROM exported WHERE metric='coverage' AND (v->>'samples')::int=0)=1`,
		`(SELECT count(*) FROM exported WHERE metric='coverage' AND (v->>'resets')::int=1 AND v->>'active'='false')=1`,
		`(SELECT sum((v->>'packets')::int) FROM exported WHERE metric='timing')=(SELECT count(*) FROM packets WHERE payload_type=0 AND route_type=1)`,
		`(SELECT count(*) FROM exported WHERE metric='timing' AND v->>'elapsed_minute'='1')=1`,
		`(SELECT count(*) FROM exported WHERE metric='timing' AND v->>'status'='censored')=1`,
		`(SELECT sum((v->>'packets')::int) FROM exported WHERE metric='earlier_direct' AND v->>'bin'='none')=6`,
		`(SELECT sum((v->>'packets')::int) FROM exported WHERE metric='placement' AND v->>'placement'='placed')=3`,
		`(SELECT sum((v->>'packets')::int) FROM exported WHERE metric='edge' AND region='AAA' AND v->>'destination'='BBB')=3`,
		`(SELECT sum((v->>'packets')::int) FROM exported WHERE metric='relays' AND basis='world' AND family='paths' AND v->>'hops'='63' AND v->>'relays'='1')=3`,
		`(SELECT sum((v->>'receptions')::int) FROM exported WHERE metric='depth' AND basis='world' AND v->>'validity'='bytes')=5`,
		`(SELECT sum((v->>'packets')::int) FROM exported WHERE metric='channel' AND basis='world' AND family='traffic' AND v->>'rule'='sample')=1`,
		`(SELECT sum((v->>'matches')::int) FROM exported WHERE metric='candidates' AND basis='world' AND v->>'side'='src')=2`,
		`(SELECT (v->>'seconds')::numeric FROM exported WHERE metric='discovery' AND basis='world' AND v->>'level'='3' AND v->>'estimate_ms'='210')=0.31`,
		`NOT EXISTS((SELECT region,sum((v->>'packets')::int),sum((v->>'receptions')::int),sum((v->>'airtime_ms')::numeric)
 FROM exported WHERE metric='matrix' AND family='load' AND basis='hearing' GROUP BY 1)
 EXCEPT ALL (SELECT trim(iata),count(DISTINCT packet_hash),count(*),sum(airtime_ms)::numeric FROM packet_observations
 WHERE hop_count<>3 GROUP BY 1))`,
	}
	for _, q := range checks {
		if err = e.Pool.QueryRow(ctx, "SELECT "+q).Scan(&ok); err != nil || !ok {
			t.Errorf("%s: %v", q, err)
		}
	}
	// One new, equally near site changes the origin and moves the assigned pair.
	_, err = e.Pool.Exec(ctx, `INSERT INTO packet_observations(packet_hash,observer_id,iata,heard_at,path_length_byte,hash_size,hop_count)
 SELECT packet_hash,md5('5')::uuid,'BBB',first_heard_at,0,1,0 FROM packets WHERE payload_type=0 AND route_type=1
 ON CONFLICT DO NOTHING`)
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range e.families() {
		if f.Name == "capture" || f.Name == "geography" || f.Name == "timing" {
			run(f, end)
		}
	}
	if err = e.Pool.QueryRow(ctx, `SELECT (SELECT sum((v->>'packets')::int) FROM exported WHERE metric='placement' AND v->>'placement'='tied')=2
 AND (SELECT sum((v->>'packets')::int) FROM exported WHERE metric='timing' AND region='BBB')=2`).Scan(&ok); err != nil || !ok {
		t.Fatal("late attribution", err)
	}

}

func BenchmarkCapture(b *testing.B) {
	for _, n := range []int{1000, 500000} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			e := fixture(b)
			ctx := context.Background()
			end := time.Now().UTC().Truncate(time.Hour)
			_, err := e.Pool.Exec(ctx, `INSERT INTO advanced_installation DEFAULT VALUES;
 INSERT INTO iata_codes(iata,display_name) SELECT lpad(i::text,3,'0'),'site' FROM generate_series(0,99)i;
 INSERT INTO observers(id,public_key) SELECT md5(i::text)::uuid,decode(md5(i::text),'hex') FROM generate_series(0,3999)i;
 INSERT INTO packets(packet_hash,payload_type,payload_version,route_type,raw_payload,raw_header,first_heard_at,last_heard_at)
 SELECT decode(md5(i::text),'hex'),i%12,0,i%4,''::bytea,'a'::bytea,$1::timestamptz-interval '30 minutes',$1 FROM generate_series(0,$2/8-1)i;
 INSERT INTO packet_observations(packet_hash,observer_id,iata,heard_at,path_length_byte,hash_size,hop_count,path_bytes,airtime_ms)
 SELECT decode(md5((i/8)::text),'hex'),md5((i%4000)::text)::uuid,lpad((i%100)::text,3,'0'),
 $1::timestamptz-interval '30 minutes',8,1,8,substring(decode(md5(i::text),'hex') from 1 for 8),100 FROM generate_series(0,$2-1)i;
 ANALYZE packets; ANALYZE packet_observations;`, pgx.QueryExecModeSimpleProtocol, end, n)
			if err != nil {
				b.Fatal(err)
			}
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				err = pgx.BeginFunc(ctx, e.Pool, func(tx pgx.Tx) error { return e.build(ctx, tx, job{e.families()[0], end, "test"}) })
				if err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()
			var staged, pages int64
			if err = e.Pool.QueryRow(ctx, `SELECT pg_total_relation_size('advanced_packets')+pg_total_relation_size('advanced_hearings'),
 pg_total_relation_size('advanced_batches')+pg_total_relation_size('advanced_pages')`).Scan(&staged, &pages); err != nil {
				b.Fatal(err)
			}
			b.ReportMetric(float64(staged), "stage-B")
			b.ReportMetric(float64(pages), "published-B")
		})
	}
}

// BenchmarkWindow uses two days of distinct branches at the named daily volume.
func BenchmarkWindow(b *testing.B) {
	for _, packets := range []int{3000, 1500000} {
		b.Run(fmt.Sprint(packets), func(b *testing.B) {
			e := fixture(b)
			ctx := context.Background()
			end := time.Now().UTC().Truncate(24 * time.Hour)
			_, err := e.Pool.Exec(ctx, `INSERT INTO advanced_installation DEFAULT VALUES;
 INSERT INTO advanced_packets(t,hash,pt,rt,hdr,payload,decoded)
 SELECT $1::timestamptz-interval '48 hours'+(i-1)*interval '24 hours'/$2,
 decode(md5(i::text),'hex'),CASE WHEN i%3=0 THEN 5 ELSE i%10 END,
 CASE WHEN i%11=0 THEN 2 ELSE i%2 END,1,110,false FROM generate_series(1,2*$2)i;
 INSERT INTO advanced_hearings
 SELECT t,t,hash,CASE WHEN k=8 AND get_byte(hash,0)<32 THEN ''
 ELSE ((get_byte(hash,0)*256+get_byte(hash,1)+k/5)%620)::text END,
 100,'valid',8,1,substring(hash from k for 8),false
 FROM advanced_packets CROSS JOIN generate_series(1,8)k;
 ANALYZE advanced_packets; ANALYZE advanced_hearings;`, pgx.QueryExecModeSimpleProtocol, end, packets)
			if err != nil {
				b.Fatal(err)
			}
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				for _, f := range e.families() {
					if f.Name != "paths" && f.Name != "geography" && f.Name != "comparison" {
						continue
					}
					start := time.Now()
					err = pgx.BeginFunc(ctx, e.Pool, func(tx pgx.Tx) error {
						if _, err := tx.Exec(ctx, "SET LOCAL jit=off; SET LOCAL max_parallel_workers_per_gather=0; SET LOCAL work_mem='32MB'"); err != nil {
							return err
						}
						return e.build(ctx, tx, job{f, end, "test"})
					})
					if err != nil {
						b.Fatal(err)
					}
					b.ReportMetric(time.Since(start).Seconds(), f.Name+"-s")
				}
			}
		})
	}
}
