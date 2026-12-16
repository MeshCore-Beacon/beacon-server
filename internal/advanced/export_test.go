// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package advanced

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/MeshCore-Beacon/beacon-server/internal/config"
	"github.com/jackc/pgx/v5"
)

func TestOptIn(t *testing.T) {
	key := strings.Repeat("x", 32)
	var e Engine
	if err := e.Config.Validate(); err != nil || e.Config.Enabled || e.Config.Export || e.Config.Labels {
		t.Fatal(e.Config, err)
	}
	e.Config.Export = true
	if e.Export(key, "") != nil {
		t.Fatal("disabled")
	}
	e.Config.Enabled = true
	e.Config.Export = false
	if e.Export(key, "") != nil {
		t.Fatal("collection granted export")
	}
	e.Config.Export = true
	if e.Export(key, key) != nil || e.Export("short", "") != nil {
		t.Fatal("unsafe key")
	}
	for _, a := range []config.Advanced{{Enabled: true, Paths: true}, {Jobs: -1}, {Enabled: true, Packets: true, Staging: 48 * time.Hour}, {EstimateMS: -1}, {Rules: []config.AdvancedRule{{ID: "x"}}}} {
		if a.Validate() == nil {
			t.Fatal("invalid setting accepted", a)
		}
	}
}

func TestInvalidWindowNeedsNoDatabase(t *testing.T) {
	e := Engine{Config: config.Advanced{Enabled: true, Retention: 24 * time.Hour}}
	for _, tc := range []struct {
		query string
		want  int
	}{
		{"from=bad", http.StatusBadRequest},
		{"until=2026-01-02T00:00:00Z", http.StatusBadRequest},
		{"from=2026-01-02T00:00:00Z&until=2026-01-02T00:00:00Z", http.StatusBadRequest},
		{"from=2026-01-01T00:00:00Z&until=2026-01-09T00:00:00Z", http.StatusBadRequest},
		{"from=2000-01-01T00:00:00Z&until=2000-01-02T00:00:00Z", http.StatusGone},
	} {
		w := httptest.NewRecorder()
		e.changes(w, httptest.NewRequest(http.MethodGet, "/advanced/changes?"+tc.query, nil))
		if w.Code != tc.want {
			t.Errorf("%s: got %d, want %d", tc.query, w.Code, tc.want)
		}
	}
}

func TestIntegrationPublication(t *testing.T) {
	e := fixture(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Hour)
	h := now.Add(-4 * time.Hour)
	exec := func(q string, args ...any) {
		t.Helper()
		if _, err := e.Pool.Exec(ctx, q, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`INSERT INTO analytics_rollup_hours(hour,status,rolled_at)
 SELECT h,'complete',now() FROM generate_series($1::timestamptz,$1::timestamptz+interval '1 hour',interval '1 hour') h`, h)
	exec("INSERT INTO analytics_dirty_hours(hour) VALUES($1)", h)
	pass := func() {
		t.Helper()
		if err := e.Pass(ctx); err != nil {
			t.Fatal(err)
		}
	}
	pass()
	check := func(q string, expected int) {
		t.Helper()
		var actual int
		if err := e.Pool.QueryRow(ctx, q).Scan(&actual); err != nil || actual != expected {
			t.Fatalf("%s got %d want %d: %v", q, actual, expected, err)
		}
	}
	check("select count(*) from advanced_jobs", 2)
	exec("delete from analytics_dirty_hours")
	pass()
	check("select count(*) from advanced_jobs", 4)
	exec(`INSERT INTO analytics_hourly_observer_identity(hour,iata,observer_id,observation_count)
 SELECT $1,'AAA',md5(i::text)::uuid,1 FROM generate_series(1,201)i`, h)
	exec("update analytics_rollup_hours set rolled_at=clock_timestamp()")
	pass()
	check("select max(revision) from advanced_batches", 1)
	check("select count(*) from advanced_pages", 2)
	key := strings.Repeat("x", 32)
	e.Config.Export = true
	handler := e.Export(key, "")
	get := func(path, token string, status int) string {
		t.Helper()
		rec := httptest.NewRecorder()
		r := httptest.NewRequest(http.MethodGet, path, nil)
		if token != "" {
			r.Header.Set("Authorization", "Bearer "+token)
		}
		handler.ServeHTTP(rec, r)
		if rec.Code != status {
			t.Fatalf("%s got %d expected %d: %s", path, rec.Code, status, rec.Body.String())
		}
		return rec.Body.String()
	}
	get("/changes", "", 401)
	get("/changes", "bad", 401)
	get("/changes?after=-1", key, 400)
	get("/changes?from=invalid", key, 400)
	var c Capabilities
	if err := json.Unmarshal([]byte(get("/capabilities", key, 200)), &c); err != nil || len(c.Families) == 0 || c.Families[0].Count != 2 || c.Families[0].FirstEnd == nil || !c.Families[0].FirstEnd.Equal(h.Add(time.Hour)) || c.Families[0].Latest.Location() != time.UTC {
		t.Fatal(c, err)
	}
	var m Manifest
	if err := json.Unmarshal([]byte(get("/changes", key, 200)), &m); err != nil || len(m.Batches) != 5 {
		t.Fatal(m, err)
	}
	path := fmt.Sprintf("/batches/%d", m.Next)
	if strings.Count(get(path, key, 200), "identity") != 200 || strings.Count(get(path+"?page=1", key, 200), "identity") != 1 {
		t.Fatal("wrong page sizes")
	}
	exec("update analytics_hourly_observer_identity set observation_count=2")
	exec("update analytics_rollup_hours set rolled_at=clock_timestamp()")
	pass()
	check("select max(revision) from advanced_batches", 2)
	get(path+"?page=1", key, 410)
	pass()
	check("select max(revision) from advanced_batches", 2)
	e.Config.Enabled = false
	e.Config.Retention = time.Hour
	pass()
	check("select count(*) from advanced_batches", 0)
	get("/changes", key, 410)
}

func TestIntegrationRollback(t *testing.T) {
	e := fixture(t)
	ctx := context.Background()
	tx, err := e.Pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if err = e.build(ctx, tx, job{e.families()[0], time.Now().UTC().Truncate(time.Hour), "test"}); err != nil {
		t.Fatal(err)
	}
	if err = tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	var n int
	if err = e.Pool.QueryRow(ctx, "select count(*) from advanced_jobs").Scan(&n); err != nil || n != 0 {
		t.Fatal(n, err)
	}
	if _, err = e.ReadPage(ctx, 1, 0); err != pgx.ErrNoRows {
		t.Fatal(err)
	}
}

func TestIntegrationStagingCoverage(t *testing.T) {
	e := fixture(t)
	ctx := context.Background()
	end := time.Now().UTC().Add(-2 * time.Hour).Truncate(24 * time.Hour)
	e.Config.Staging = 120 * time.Hour
	e.Config.Jobs = 1
	exec := func(q string) {
		t.Helper()
		args := []any{}
		if strings.Contains(q, "$1") {
			args = []any{pgx.QueryExecModeSimpleProtocol, end}
		}
		if _, err := e.Pool.Exec(ctx, q, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`INSERT INTO analytics_rollup_hours(hour,status,rolled_at)
 SELECT h,'complete',date_trunc('second',now()) FROM generate_series($1::timestamptz-interval '24 hour',$1::timestamptz,interval '1 hour') h;
 UPDATE analytics_raw_state SET raw_deleted_before=$1;
 INSERT INTO advanced_installation DEFAULT VALUES`)
	if _, err := e.Pool.Exec(ctx, `INSERT INTO advanced_jobs(family,finish,definition,source)
 SELECT 'capture',hour+interval '1 hour',$1,to_char(rolled_at,'YYYY-MM-DD"T"HH24:MI:SS"Z"')
 FROM analytics_rollup_hours`, e.version()); err != nil {
		t.Fatal(err)
	}
	next := func() string {
		t.Helper()
		tx, err := e.Pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback(ctx)
		j, err := e.next(ctx, tx)
		if err != nil || j == nil {
			t.Fatal(err)
		}
		return j.Name
	}
	if got := next(); got != "geography" {
		t.Fatalf("intact staging after raw deletion: %s", got)
	}
	exec(`INSERT INTO analytics_dirty_hours(hour) VALUES($1::timestamptz-interval '1 hour')`)
	if got := next(); got != "core" {
		t.Fatalf("queued hour closed a window: %s", got)
	}
	exec(`DELETE FROM analytics_dirty_hours`)
	e.Config.Enabled = false
	e.Config.Staging = time.Hour
	if err := e.Pass(ctx); err != nil {
		t.Fatal(err)
	}
	e.Config.Enabled = true
	e.Config.Staging = 120 * time.Hour
	if got := next(); got != "core" {
		t.Fatalf("purged staging reused: %s", got)
	}
}
