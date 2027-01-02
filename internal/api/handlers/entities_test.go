// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package handlers

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/MeshCore-Beacon/beacon-server/internal/api"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// windowReader records how the reads behind the newer query parameters were called.
type windowReader struct {
	stubReader
	query        api.EntityQuery
	exact        bool
	since, until time.Time
}

func (r *windowReader) FindEntities(_ context.Context, q api.EntityQuery) (api.EntityMatches, error) {
	r.query = q
	return api.EntityMatches{}, nil
}

func (r *windowReader) GetNodeActivity(context.Context, uuid.UUID, time.Duration) (*api.NodeActivity, error) {
	r.exact = false
	return &api.NodeActivity{}, nil
}

func (r *windowReader) GetNodeActivityExact(context.Context, uuid.UUID, time.Duration) (*api.NodeActivity, error) {
	r.exact = true
	return &api.NodeActivity{}, nil
}

func (r *windowReader) GetStatsPayloadBreakdown(_ context.Context, _ []string, since, until time.Time) ([]api.PayloadBreakdownItem, error) {
	r.since, r.until = since, until
	return nil, nil
}

func ask(h http.Handler, target string) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, target, nil))
	return w
}

func TestFindEntitiesHandler(t *testing.T) {
	r := &windowReader{}
	r.getRegionBySlug = func(_ context.Context, slug string) (*api.Region, error) {
		if slug != "west" {
			return nil, pgx.ErrNoRows
		}
		return &api.Region{IATAs: []string{"GOT"}}, nil
	}
	h := EntitiesRouter(r)
	w := ask(h, "/?kind=node&iatas=sto&region=west&limit=3&query="+url.QueryEscape(" Hill "))
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"items":[]`) {
		t.Fatalf("HTTP %d: %s", w.Code, w.Body)
	}
	if want := (api.EntityQuery{Text: "Hill", Kind: "node", IATAs: []string{"STO", "GOT"}, Limit: 3}); !reflect.DeepEqual(r.query, want) {
		t.Errorf("query %+v", r.query)
	}
	for target, want := range map[string]int{
		"/": 400, "/?query=+": 400, "/?query=a%00b": 400, "/?query=a%ffb": 400, "/?query=" + strings.Repeat("x", 257): 400, "/?query=a&kind=gateway": 400, "/?query=a&limit=0": 400, "/?query=a&region=nowhere": 400,
	} {
		if w := ask(h, target); w.Code != want {
			t.Errorf("%.40s: HTTP %d %s, want %d", target, w.Code, w.Body, want)
		}
	}
}

func TestExactActivityIsOptIn(t *testing.T) {
	r := &windowReader{}
	h := NodesRouter(r, false)
	for query, want := range map[string]bool{"": false, "?exact=false": false, "?exact=true": true} {
		if w := ask(h, "/00000000-0000-0000-0000-000000000001/activity"+query); w.Code != http.StatusOK || r.exact != want {
			t.Errorf("%q: HTTP %d exact %v", query, w.Code, r.exact)
		}
	}
	if w := ask(h, "/00000000-0000-0000-0000-000000000001/activity?exact=maybe"); w.Code != http.StatusBadRequest {
		t.Errorf("exact=maybe: HTTP %d", w.Code)
	}
}

func TestPayloadBreakdownUntil(t *testing.T) {
	r := &windowReader{}
	h := StatsRouter(r, StatsOptions{})
	if w := ask(h, "/payload-breakdown?since=1767225600000&until=1767312000000"); w.Code != http.StatusOK || r.since.UnixMilli() != 1767225600000 || r.until.UnixMilli() != 1767312000000 {
		t.Errorf("HTTP %d, %s to %s", w.Code, r.since, r.until)
	}
	if w := ask(h, "/payload-breakdown"); w.Code != http.StatusOK || !r.until.IsZero() {
		t.Errorf("no until: HTTP %d, until %s", w.Code, r.until)
	}
	for _, bad := range []string{"until=soon", "since=2&until=1", "since=5&until=5"} {
		if w := ask(h, "/payload-breakdown?"+bad); w.Code != http.StatusBadRequest {
			t.Errorf("%s: HTTP %d", bad, w.Code)
		}
	}
}
