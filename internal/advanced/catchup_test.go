// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package advanced

import (
	"compress/gzip"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/MeshCore-Beacon/beacon-server/internal/api/middleware"
	"github.com/MeshCore-Beacon/beacon-server/internal/config"
)

type revisionInfo struct {
	Cursor                          int64
	Revision, Rows, Pages           int
	Checksum, Family, Basis, Region string
	Regional                        bool
	Until                           string `json:"observations_until"`
}

func (f regionFixture) verifyBatch(r revisionInfo, pages []Page) {
	f.t.Helper()
	h := sha256.New()
	n := 0
	for i, p := range pages {
		if p.Cursor != r.Cursor || p.Page != i || p.Pages != r.Pages {
			f.t.Fatalf("wrong page %d of %d", i, r.Cursor)
		}
		// Recreate the original jsonb row text from the bytes received over HTTP.
		var items []string
		if err := f.Pool.QueryRow(f.t.Context(), `SELECT ARRAY(SELECT v::text FROM jsonb_array_elements($1::jsonb) v)`, p.Rows).Scan(&items); err != nil {
			f.t.Fatal(err)
		}
		for _, v := range items {
			fmt.Fprintf(h, "%x", sha256.Sum256([]byte(v)))
			n++
		}
	}
	if r.Pages != len(pages) || n != r.Rows || fmt.Sprintf("%x", h.Sum(nil)) != r.Checksum {
		f.t.Fatalf("revision %d checksum or size mismatch", r.Cursor)
	}
}

func TestCatchUp(t *testing.T) {
	f := regional(t)
	f.Config.Export = true
	f.exec(`INSERT INTO analytics_hourly_iata_observations(hour,iata,observation_count)
 SELECT $1::timestamptz-interval '1 hour',lpad(i::text,3,'0'),1 FROM generate_series(1,100)i`, f.end)
	f.run("core")
	token := strings.Repeat("x", 32)
	handler := f.Export(token, "")
	get := func(h http.Handler, path string, status int, out any) {
		t.Helper()
		w := httptest.NewRecorder()
		req := httptest.NewRequest("GET", path, nil)
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Accept-Encoding", "gzip")
		h.ServeHTTP(w, req)
		if w.Code != status {
			t.Fatalf("%s: %d", path, w.Code)
		}
		if out == nil {
			return
		}
		var body io.Reader = w.Body
		if w.Header().Get("Content-Encoding") == "gzip" {
			reader, err := gzip.NewReader(w.Body)
			if err != nil {
				t.Fatal(err)
			}
			defer reader.Close()
			body = reader
		} else if strings.Contains(path, "inline=true") {
			t.Fatal("uncompressed manifest")
		}
		if err := json.NewDecoder(body).Decode(out); err != nil {
			t.Fatal(err)
		}
	}
	for _, query := range []string{"family=other", "basis=any", "inline=bad", "family=core&family=pairs", "basis="} {
		get(handler, "/changes?"+query, 400, nil)
	}
	path := "/changes?family=core&basis=hearing&inline=true"
	limited := middleware.RateLimit(config.ResolvedRateLimitConfig{Enabled: true, RequestsPerMinute: 1, Burst: 1})(handler)
	var m Manifest
	get(limited, path, 200, &m)
	get(limited, path, 429, nil)
	if len(m.Inline) != 100 || len(m.Batches) != 100 {
		t.Fatalf("got %d pages and %d revisions", len(m.Inline), len(m.Batches))
	}
	revision := func(m Manifest, i int) revisionInfo {
		var v revisionInfo
		if err := json.Unmarshal(m.Batches[i], &v); err != nil {
			t.Fatal(err)
		}
		if !v.Regional || v.Until == "" || v.Family != "core" {
			t.Fatalf("missing revision metadata %+v", v)
		}
		return v
	}
	for i, p := range m.Inline {
		v := revision(m, i)
		if v.Basis != "hearing" || v.Revision != 1 {
			t.Fatal(v)
		}
		f.verifyBatch(v, []Page{p})
	}
	var world Manifest
	get(handler, "/changes?family=core&basis=world", 200, &world)
	if len(world.Batches) != 1 || len(world.Inline) != 0 || revision(world, 0).Basis != "world" {
		t.Fatal("world filter")
	}
	var drained Manifest
	get(handler, fmt.Sprintf("%s&after=%d", path, m.Next), 200, &drained)
	if len(drained.Batches) != 0 || drained.Next != m.Next {
		t.Fatal("unexpected cursor")
	}
	f.exec(`INSERT INTO analytics_hourly_observer_identity(hour,iata,observer_id,observation_count)
 SELECT $1::timestamptz-interval '1 hour','001',md5(i::text)::uuid,1 FROM generate_series(1,201)i`, f.end)
	f.run("core")
	var late Manifest
	get(handler, fmt.Sprintf("%s&after=%d", path, m.Next), 200, &late)
	if len(late.Batches) != 1 || len(late.Inline) != 0 {
		t.Fatal("partial inline replacement")
	}
	v := revision(late, 0)
	if v.Revision != 2 || v.Pages != 2 || v.Region != "001" {
		t.Fatal(v)
	}
	pages := make([]Page, v.Pages)
	for i := range pages {
		get(handler, fmt.Sprintf("/batches/%d?page=%d", v.Cursor, i), 200, &pages[i])
	}
	f.verifyBatch(v, pages)
	f.exec("DELETE FROM analytics_hourly_observer_identity; DELETE FROM analytics_hourly_iata_observations WHERE iata='001'")
	f.run("core")
	get(handler, fmt.Sprintf("/batches/%d", v.Cursor), 410, nil)
	var empty Manifest
	get(handler, fmt.Sprintf("%s&after=%d", path, late.Next), 200, &empty)
	if len(empty.Batches) != 1 || len(empty.Inline) != 1 || revision(empty, 0).Rows != 0 {
		t.Fatal("missing empty replacement")
	}
	f.verifyBatch(revision(empty, 0), empty.Inline)
}
