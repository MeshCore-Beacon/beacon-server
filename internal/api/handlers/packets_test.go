// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package handlers

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/MeshCore-Beacon/beacon-server/internal/api"
	"github.com/go-chi/chi/v5"
)

func TestGetPacket_InvalidHex(t *testing.T) {
	r := chi.NewRouter()
	r.Get("/packets/{packetHash}", getPacket(stubReader{}))
	req := httptest.NewRequest(http.MethodGet, "/packets/nothex!!", nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != http.StatusBadRequest {
		t.Errorf("expected 400, got %d", w.Code)
	}
}

func TestListPackets_InvalidPayloadType(t *testing.T) {
	r := chi.NewRouter()
	r.Get("/packets", listPackets(stubReader{}))
	req := httptest.NewRequest(http.MethodGet, "/packets?payloadType=notanint", nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != http.StatusBadRequest {
		t.Errorf("expected 400, got %d", w.Code)
	}
}

func TestListPackets_InvalidRouteType(t *testing.T) {
	r := chi.NewRouter()
	r.Get("/packets", listPackets(stubReader{}))
	req := httptest.NewRequest(http.MethodGet, "/packets?routeType=notanint", nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != http.StatusBadRequest {
		t.Errorf("expected 400, got %d", w.Code)
	}
}

func TestListPackets_InvalidSince(t *testing.T) {
	r := chi.NewRouter()
	r.Get("/packets", listPackets(stubReader{}))
	req := httptest.NewRequest(http.MethodGet, "/packets?since=notanint", nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != http.StatusBadRequest {
		t.Errorf("expected 400, got %d", w.Code)
	}
}

func TestListPackets_InvalidUntil(t *testing.T) {
	r := chi.NewRouter()
	r.Get("/packets", listPackets(stubReader{}))
	req := httptest.NewRequest(http.MethodGet, "/packets?until=notanint", nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != http.StatusBadRequest {
		t.Errorf("expected 400, got %d", w.Code)
	}
}

func TestListPackets_InvalidCursor(t *testing.T) {
	r := chi.NewRouter()
	r.Get("/packets", listPackets(stubReader{}))
	req := httptest.NewRequest(http.MethodGet, "/packets?cursor=notanint", nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != http.StatusBadRequest {
		t.Errorf("expected 400, got %d", w.Code)
	}
}

func TestListPackets_InvalidLimit(t *testing.T) {
	r := chi.NewRouter()
	r.Get("/packets", listPackets(stubReader{}))
	req := httptest.NewRequest(http.MethodGet, "/packets?limit=notanint", nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != http.StatusBadRequest {
		t.Errorf("expected 400, got %d", w.Code)
	}
}

func TestListPacketsBackfill_MissingAfterID(t *testing.T) {
	r := chi.NewRouter()
	r.Get("/packets/backfill", listPacketsBackfill(stubReader{}))
	req := httptest.NewRequest(http.MethodGet, "/packets/backfill", nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != http.StatusBadRequest {
		t.Errorf("expected 400, got %d", w.Code)
	}
}

func TestListPacketsBackfill_InvalidAfterID(t *testing.T) {
	r := chi.NewRouter()
	r.Get("/packets/backfill", listPacketsBackfill(stubReader{}))
	req := httptest.NewRequest(http.MethodGet, "/packets/backfill?afterObservationId=notanint", nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != http.StatusBadRequest {
		t.Errorf("expected 400, got %d", w.Code)
	}
}

func TestListPacketsBackfill_InvalidLimit(t *testing.T) {
	r := chi.NewRouter()
	r.Get("/packets/backfill", listPacketsBackfill(stubReader{}))
	req := httptest.NewRequest(http.MethodGet, "/packets/backfill?afterObservationId=1&limit=notanint", nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != http.StatusBadRequest {
		t.Errorf("expected 400, got %d", w.Code)
	}
}

func TestListPackets_OK(t *testing.T) {
	r := chi.NewRouter()
	r.Get("/packets", listPackets(stubReader{
		listPackets: func(_ context.Context, _, _ []int16, _ []string, _ []string, _, _ time.Time, _ int64, _ *api.PacketCursor, _ int32) (api.PacketPage, error) {
			return api.PacketPage{Page: api.Page[api.PacketSummary]{Items: []api.PacketSummary{{PacketHash: "deadbeef"}}}}, nil
		},
	}))
	req := httptest.NewRequest(http.MethodGet, "/packets", nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Errorf("expected 200, got %d", w.Code)
	}
}

func TestListPackets_PluralParams_PassedThrough(t *testing.T) {
	var gotPayloadTypes, gotRouteTypes []int16
	var gotScopes []string
	r := chi.NewRouter()
	r.Get("/packets", listPackets(stubReader{
		listPackets: func(_ context.Context, payloadTypes, routeTypes []int16, _ []string, scopes []string, _, _ time.Time, _ int64, _ *api.PacketCursor, _ int32) (api.PacketPage, error) {
			gotPayloadTypes = payloadTypes
			gotRouteTypes = routeTypes
			gotScopes = scopes
			return api.PacketPage{Page: api.Page[api.PacketSummary]{}}, nil
		},
	}))
	req := httptest.NewRequest(http.MethodGet, "/packets?payloadTypes=2,4&routeTypes=0,1&scopes=%23bc,%23west", nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Errorf("expected 200, got %d", w.Code)
	}
	if len(gotPayloadTypes) != 2 || gotPayloadTypes[0] != 2 || gotPayloadTypes[1] != 4 {
		t.Errorf("expected payloadTypes [2 4], got %v", gotPayloadTypes)
	}
	if len(gotRouteTypes) != 2 || gotRouteTypes[0] != 0 || gotRouteTypes[1] != 1 {
		t.Errorf("expected routeTypes [0 1], got %v", gotRouteTypes)
	}
	if len(gotScopes) != 2 || gotScopes[0] != "#bc" || gotScopes[1] != "#west" {
		t.Errorf("expected scopes [#bc #west], got %v", gotScopes)
	}
}

func TestListPackets_SingularParams_StillWork(t *testing.T) {
	var gotPayloadTypes, gotRouteTypes []int16
	var gotScopes []string
	r := chi.NewRouter()
	r.Get("/packets", listPackets(stubReader{
		listPackets: func(_ context.Context, payloadTypes, routeTypes []int16, _ []string, scopes []string, _, _ time.Time, _ int64, _ *api.PacketCursor, _ int32) (api.PacketPage, error) {
			gotPayloadTypes = payloadTypes
			gotRouteTypes = routeTypes
			gotScopes = scopes
			return api.PacketPage{Page: api.Page[api.PacketSummary]{}}, nil
		},
	}))
	req := httptest.NewRequest(http.MethodGet, "/packets?payloadType=4&routeType=1&scope=%23bc", nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Errorf("expected 200, got %d", w.Code)
	}
	if len(gotPayloadTypes) != 1 || gotPayloadTypes[0] != 4 {
		t.Errorf("expected payloadTypes [4], got %v", gotPayloadTypes)
	}
	if len(gotRouteTypes) != 1 || gotRouteTypes[0] != 1 {
		t.Errorf("expected routeTypes [1], got %v", gotRouteTypes)
	}
	if len(gotScopes) != 1 || gotScopes[0] != "#bc" {
		t.Errorf("expected scopes [#bc], got %v", gotScopes)
	}
}

func TestListPackets_PluralParams_TakePrecedenceOverSingular(t *testing.T) {
	// Mirrors parseIATAs' precedence: when both are present, the plural param wins outright
	// rather than merging with the singular one.
	var gotPayloadTypes []int16
	r := chi.NewRouter()
	r.Get("/packets", listPackets(stubReader{
		listPackets: func(_ context.Context, payloadTypes, _ []int16, _ []string, _ []string, _, _ time.Time, _ int64, _ *api.PacketCursor, _ int32) (api.PacketPage, error) {
			gotPayloadTypes = payloadTypes
			return api.PacketPage{Page: api.Page[api.PacketSummary]{}}, nil
		},
	}))
	req := httptest.NewRequest(http.MethodGet, "/packets?payloadType=9&payloadTypes=2,4", nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Errorf("expected 200, got %d", w.Code)
	}
	if len(gotPayloadTypes) != 2 || gotPayloadTypes[0] != 2 || gotPayloadTypes[1] != 4 {
		t.Errorf("expected payloadTypes [2 4] (plural wins), got %v", gotPayloadTypes)
	}
}

func TestListPackets_InvalidPayloadTypes(t *testing.T) {
	r := chi.NewRouter()
	r.Get("/packets", listPackets(stubReader{}))
	req := httptest.NewRequest(http.MethodGet, "/packets?payloadTypes=2,notanint", nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != http.StatusBadRequest {
		t.Errorf("expected 400, got %d", w.Code)
	}
}

func TestListPackets_InvalidRouteTypes(t *testing.T) {
	r := chi.NewRouter()
	r.Get("/packets", listPackets(stubReader{}))
	req := httptest.NewRequest(http.MethodGet, "/packets?routeTypes=0,notanint", nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != http.StatusBadRequest {
		t.Errorf("expected 400, got %d", w.Code)
	}
}

func TestGetPacket_OK(t *testing.T) {
	r := chi.NewRouter()
	r.Get("/packets/{packetHash}", getPacket(stubReader{
		getPacket: func(_ context.Context, hash []byte) (*api.Packet, error) {
			return &api.Packet{PacketHash: "deadbeef"}, nil
		},
	}))
	req := httptest.NewRequest(http.MethodGet, "/packets/deadbeef", nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Errorf("expected 200, got %d", w.Code)
	}
}

func TestListPacketsBackfill_TypeFilters(t *testing.T) {
	for _, tc := range []struct {
		query          string
		code           int
		payload, route int16
	}{
		{"payloadType=abc&payloadTypeName=advert", 400, 0, 0},
		{"payloadType=32768", 400, 0, 0},
		{"routeType=abc", 400, 0, 0},
		{"payloadType=4&routeType=-32769", 400, 0, 0},
		{"", 200, -1, -1},
		{"payloadType=0&routeType=2", 200, 0, 2},
		{"payloadTypeName=advert", 200, api.PayloadTypeFromString("advert"), -1},
	} {
		t.Run(tc.query, func(t *testing.T) {
			called := false
			h := listPacketsBackfill(stubReader{listPacketsAfterID: func(_ context.Context, after int64, payload, route int16, _ []string, _ string, _ int32) ([]api.PacketSummary, error) {
				called = true
				if after != 12 || payload != tc.payload || route != tc.route {
					t.Errorf("got after=%d payload=%d route=%d", after, payload, route)
				}
				return nil, nil
			}})
			w := httptest.NewRecorder()
			h(w, httptest.NewRequest(http.MethodGet, "/packets/backfill?afterObservationId=12&"+tc.query, nil))
			if w.Code != tc.code || called != (tc.code == 200) {
				t.Fatalf("status %d, reader called %t", w.Code, called)
			}
		})
	}
}

func TestListPacketsBackfill_OK(t *testing.T) {
	r := chi.NewRouter()
	r.Get("/packets/backfill", listPacketsBackfill(stubReader{
		listPacketsAfterID: func(_ context.Context, _ int64, _, _ int16, _ []string, _ string, _ int32) ([]api.PacketSummary, error) {
			return []api.PacketSummary{{PacketHash: "deadbeef"}}, nil
		},
	}))
	req := httptest.NewRequest(http.MethodGet, "/packets/backfill?afterObservationId=1", nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Errorf("expected 200, got %d", w.Code)
	}
}

func TestHashPrefixRange(t *testing.T) {
	tests := []struct {
		in     string
		lo, hi string
	}{
		{"6ddf62fb", "6ddf62fb", "6ddf62fc"},
		{"6DDF62FB", "6ddf62fb", "6ddf62fc"},
		{"6ddf6", "6ddf60", "6ddf70"},
		{"12ff", "12ff", "1300"},
		{"0012f", "0012f0", "001300"},
		{"ffff", "ffff", ""},
		{"fffff", "fffff0", ""},
		{"6ddf62fb5b9a969e", "6ddf62fb5b9a969e", "6ddf62fb5b9a969f"},
	}
	for _, tt := range tests {
		lo, hi, err := hashPrefixRange(tt.in)
		if err != nil {
			t.Fatalf("%s: %v", tt.in, err)
		}
		if hex.EncodeToString(lo) != tt.lo || hex.EncodeToString(hi) != tt.hi {
			t.Errorf("%s: got [%x, %x), want [%s, %s)", tt.in, lo, hi, tt.lo, tt.hi)
		}
		if tt.hi == "" && hi != nil {
			t.Errorf("%s: want nil hi", tt.in)
		}
	}
	for _, bad := range []string{"", "abc", "6ddg", "6ddf62fb5b9a969e0"} {
		if _, _, err := hashPrefixRange(bad); err == nil {
			t.Errorf("%q: expected error", bad)
		}
	}
}

func TestListPackets_HashPrefix(t *testing.T) {
	var gotLo, gotHi []byte
	var gotIATAs []string
	r := chi.NewRouter()
	r.Get("/packets", listPackets(stubReader{
		listPackets: func(_ context.Context, _, _ []int16, _ []string, _ []string, _, _ time.Time, _ int64, _ *api.PacketCursor, _ int32) (api.PacketPage, error) {
			t.Error("ListPackets called for a hashPrefix search")
			return api.PacketPage{Page: api.Page[api.PacketSummary]{}}, nil
		},
		searchPacketsByHashPrefix: func(_ context.Context, lo, hi []byte, _, _ []int16, iatas []string, _ []string, _, _ time.Time, _ int64, _ int32) (api.Page[api.PacketSummary], error) {
			gotLo, gotHi, gotIATAs = lo, hi, iatas
			return api.Page[api.PacketSummary]{Items: []api.PacketSummary{{PacketHash: "6ddf62fb5b9a969e"}}}, nil
		},
	}))
	req := httptest.NewRequest(http.MethodGet, "/packets?hashPrefix=6DDF62FB&iatas=yow", nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", w.Code)
	}
	if hex.EncodeToString(gotLo) != "6ddf62fb" || hex.EncodeToString(gotHi) != "6ddf62fc" {
		t.Errorf("range = [%x, %x)", gotLo, gotHi)
	}
	if len(gotIATAs) != 1 || gotIATAs[0] != "YOW" {
		t.Errorf("iatas = %v", gotIATAs)
	}
}

func TestListPackets_HashPrefixInvalid(t *testing.T) {
	r := chi.NewRouter()
	r.Get("/packets", listPackets(stubReader{}))
	for _, q := range []string{"zz12", "abc", "00112233445566778"} {
		req := httptest.NewRequest(http.MethodGet, "/packets?hashPrefix="+q, nil)
		w := httptest.NewRecorder()
		r.ServeHTTP(w, req)
		if w.Code != http.StatusBadRequest {
			t.Errorf("%s: expected 400, got %d", q, w.Code)
		}
	}
}

// wantError fails unless the response is status with exactly this error body.
func wantError(t *testing.T, w *httptest.ResponseRecorder, status int, message string) {
	t.Helper()
	if w.Code != status {
		t.Fatalf("status = %d, want %d; body %s", w.Code, status, w.Body.String())
	}
	var body map[string]APIError
	if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode %q: %v", w.Body.String(), err)
	}
	if got := body["error"].Message; got != message {
		t.Fatalf("message = %q, want %q", got, message)
	}
}

func TestPacketsCursorPrecedence(t *testing.T) {
	const valid = "v1:1792442625019123:ab01"
	type call struct {
		listed, searched bool
		cursor           int64
		pageCursor       *api.PacketCursor
	}
	var got call
	next := "v1:1792442625019000:cd02"
	var withNext bool
	reader := stubReader{
		listPackets: func(_ context.Context, _, _ []int16, _, _ []string, _, _ time.Time, cursor int64, pageCursor *api.PacketCursor, _ int32) (api.PacketPage, error) {
			got = call{listed: true, cursor: cursor, pageCursor: pageCursor}
			page := api.PacketPage{Page: api.Page[api.PacketSummary]{Items: []api.PacketSummary{}}}
			if withNext {
				page.NextPageCursor = &next
			}
			return page, nil
		},
		searchPacketsByHashPrefix: func(_ context.Context, _, _ []byte, _, _ []int16, _, _ []string, _, _ time.Time, cursor int64, _ int32) (api.Page[api.PacketSummary], error) {
			got = call{searched: true, cursor: cursor}
			return api.Page[api.PacketSummary]{Items: []api.PacketSummary{}}, nil
		},
	}
	serve := func(url string) *httptest.ResponseRecorder {
		got = call{}
		r := chi.NewRouter()
		r.Get("/packets", listPackets(reader))
		w := httptest.NewRecorder()
		r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, url, nil))
		return w
	}

	w := serve("/packets?pageCursor=" + valid + "&cursor=1792442625000")
	if w.Code != http.StatusOK {
		t.Fatalf("both sent: status %d, body %s", w.Code, w.Body.String())
	}
	if !got.listed || got.cursor != 1792442625000 || got.pageCursor == nil || got.pageCursor.String() != valid {
		t.Fatalf("both sent: reader got %+v", got)
	}

	for _, url := range []string{
		"/packets?pageCursor=garbage",
		"/packets?pageCursor=garbage&hashPrefix=abcd",
		"/packets?pageCursor=garbage&iatas=YVR",
		"/packets?pageCursor=garbage&region=bc",
		"/packets?pageCursor=garbage&regionId=1",
		"/packets?pageCursor=v1:1:",
		"/packets?pageCursor=garbage&cursor=5",
	} {
		w := serve(url)
		wantError(t, w, http.StatusBadRequest, "invalid pageCursor")
		if got.listed || got.searched {
			t.Fatalf("%s: reader called", url)
		}
	}

	w = serve("/packets?hashPrefix=abcd&pageCursor=" + valid + "&cursor=5")
	if w.Code != http.StatusOK || !got.searched || got.cursor != 5 {
		t.Fatalf("hashPrefix: status %d, reader got %+v", w.Code, got)
	}
	if strings.Contains(w.Body.String(), "nextPageCursor") {
		t.Fatalf("hashPrefix body has nextPageCursor: %s", w.Body.String())
	}

	wantError(t, serve("/packets?cursor=abc&pageCursor="+valid), http.StatusBadRequest, "cursor must be an integer")

	for _, url := range []string{
		"/packets?cursor=9223372036854775807",
		"/packets?cursor=-5",
		"/packets?payloadTypes=,",
		"/packets?scopes=%20",
		"/packets?pageCursor=",
	} {
		if w := serve(url); w.Code != http.StatusOK {
			t.Fatalf("%s: status %d, body %s", url, w.Code, w.Body.String())
		}
		if got.pageCursor != nil {
			t.Fatalf("%s: pageCursor %v, want nil", url, got.pageCursor)
		}
	}

	withNext = true
	w = serve("/packets")
	if !strings.Contains(w.Body.String(), `"nextPageCursor":"`+next+`"`) {
		t.Fatalf("body lacks nextPageCursor: %s", w.Body.String())
	}
	withNext = false
	w = serve("/packets")
	if strings.Contains(w.Body.String(), "nextPageCursor") {
		t.Fatalf("body has nextPageCursor without one: %s", w.Body.String())
	}
}
