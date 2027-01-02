// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package handlers

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/MeshCore-Beacon/beacon-server/internal/api"
	"github.com/google/uuid"
)

// windowReader records how the reads behind the newer query parameters were called.
type windowReader struct {
	stubReader
	exact        bool
	since, until time.Time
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
