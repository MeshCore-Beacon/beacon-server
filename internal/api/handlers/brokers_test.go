// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package handlers

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/MeshCore-Beacon/beacon-server/internal/ingest"
	"github.com/go-chi/chi/v5"
)

func TestListBrokers_OK(t *testing.T) {
	r := chi.NewRouter()
	r.Get("/brokers", listBrokers([]*ingest.Worker{}))
	req := httptest.NewRequest(http.MethodGet, "/brokers", nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Errorf("expected 200, got %d", w.Code)
	}
	var result []BrokerStatus
	if err := json.NewDecoder(w.Body).Decode(&result); err != nil {
		t.Fatalf("failed to decode: %v", err)
	}
}

func TestListBrokerSources(t *testing.T) {
	get := func(sr interface {
		http.Handler
	}) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		sr.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/sources", nil))
		return w
	}
	w := get(BrokersRouter(nil, stubReader{brokerNames: []string{"letsmesh", "meshmapper"}}))
	if w.Code != http.StatusOK || strings.TrimSpace(w.Body.String()) != `[{"name":"letsmesh"},{"name":"meshmapper"}]` {
		t.Fatalf("%d %s", w.Code, w.Body)
	}
	// No broker seen is an empty list, not null.
	if w = get(BrokersRouter(nil, stubReader{})); w.Code != http.StatusOK || strings.TrimSpace(w.Body.String()) != `[]` {
		t.Fatalf("%d %s", w.Code, w.Body)
	}
	if w = get(BrokersRouter(nil, errReader{err: errors.New("down")})); w.Code != http.StatusInternalServerError {
		t.Fatalf("%d %s", w.Code, w.Body)
	}
}
