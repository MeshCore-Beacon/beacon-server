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
)

// windowReader records how the reads behind the newer query parameters were called.
type windowReader struct {
	stubReader
	since, until time.Time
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
