// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package handlers

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/MeshCore-Beacon/beacon-server/internal/api"
	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func TestGetNode_InvalidUUID(t *testing.T) {
	r := chi.NewRouter()
	r.Get("/nodes/{nodeId}", getNode(stubReader{}))
	req := httptest.NewRequest(http.MethodGet, "/nodes/not-a-uuid", nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != http.StatusBadRequest {
		t.Errorf("expected 400, got %d", w.Code)
	}
}

func TestListNodeObservations_InvalidUUID(t *testing.T) {
	r := chi.NewRouter()
	r.Get("/nodes/{nodeId}/observations", listNodeObservations(stubReader{}))
	req := httptest.NewRequest(http.MethodGet, "/nodes/bad/observations", nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != http.StatusBadRequest {
		t.Errorf("expected 400, got %d", w.Code)
	}
}

func TestListNodeObservations_InvalidCursor(t *testing.T) {
	r := chi.NewRouter()
	r.Get("/nodes/{nodeId}/observations", listNodeObservations(stubReader{}))
	req := httptest.NewRequest(http.MethodGet, "/nodes/00000000-0000-0000-0000-000000000001/observations?cursor=notanint", nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != http.StatusBadRequest {
		t.Errorf("expected 400, got %d", w.Code)
	}
}

func TestListNodeObservations_InvalidLimit(t *testing.T) {
	r := chi.NewRouter()
	r.Get("/nodes/{nodeId}/observations", listNodeObservations(stubReader{}))
	req := httptest.NewRequest(http.MethodGet, "/nodes/00000000-0000-0000-0000-000000000001/observations?limit=notanint", nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != http.StatusBadRequest {
		t.Errorf("expected 400, got %d", w.Code)
	}
}

func TestListNodes_InvalidType(t *testing.T) {
	r := chi.NewRouter()
	r.Get("/nodes", listNodes(stubReader{}))
	req := httptest.NewRequest(http.MethodGet, "/nodes?type=notanint", nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != http.StatusBadRequest {
		t.Errorf("expected 400, got %d", w.Code)
	}
}

func TestListNodes_InvalidLimit(t *testing.T) {
	r := chi.NewRouter()
	r.Get("/nodes", listNodes(stubReader{}))
	req := httptest.NewRequest(http.MethodGet, "/nodes?limit=notanint", nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != http.StatusBadRequest {
		t.Errorf("expected 400, got %d", w.Code)
	}
}

func TestListNodes_InvalidCursor(t *testing.T) {
	r := chi.NewRouter()
	r.Get("/nodes", listNodes(stubReader{}))
	req := httptest.NewRequest(http.MethodGet, "/nodes?cursor=notanint", nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != http.StatusBadRequest {
		t.Errorf("expected 400, got %d", w.Code)
	}
}

func TestListNodes_InvalidPubkey(t *testing.T) {
	r := chi.NewRouter()
	r.Get("/nodes", listNodes(stubReader{}))
	req := httptest.NewRequest(http.MethodGet, "/nodes?pubkey=nothex!!", nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != http.StatusBadRequest {
		t.Errorf("expected 400, got %d", w.Code)
	}
}

func TestListNodes_InvalidSupportsMultibytePaths(t *testing.T) {
	r := chi.NewRouter()
	r.Get("/nodes", listNodes(stubReader{}))
	req := httptest.NewRequest(http.MethodGet, "/nodes?supportsMultibytePaths=notabool", nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != http.StatusBadRequest {
		t.Errorf("expected 400, got %d", w.Code)
	}
}

func TestListNodes_InvalidSupportsMultibyteTraces(t *testing.T) {
	r := chi.NewRouter()
	r.Get("/nodes", listNodes(stubReader{}))
	req := httptest.NewRequest(http.MethodGet, "/nodes?supportsMultibyteTraces=notabool", nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != http.StatusBadRequest {
		t.Errorf("expected 400, got %d", w.Code)
	}
}

func TestListNodes_OK(t *testing.T) {
	nodeID := uuid.MustParse("00000000-0000-0000-0000-000000000001")
	r := chi.NewRouter()
	r.Get("/nodes", listNodes(stubReader{
		listNodes: func(_ context.Context, _ int16, _ []string, _, _, _ *bool, _ []byte, _, _, _ string, _ int64, _ *api.NodeCursor, _ int32, _ bool) (api.NodePage, error) {
			return api.NodePage{Page: api.Page[api.NodeSummary]{Items: []api.NodeSummary{{ID: nodeID}}}}, nil
		},
	}))
	req := httptest.NewRequest(http.MethodGet, "/nodes", nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Errorf("expected 200, got %d", w.Code)
	}
}

func TestListNodes_NeighborsParam_PassedThrough(t *testing.T) {
	nodeID := uuid.MustParse("00000000-0000-0000-0000-000000000001")
	neighborID := uuid.MustParse("00000000-0000-0000-0000-000000000002")
	var gotIncludeNeighbors bool
	r := chi.NewRouter()
	r.Get("/nodes", listNodes(stubReader{
		listNodes: func(_ context.Context, _ int16, _ []string, _, _, _ *bool, _ []byte, _, _, _ string, _ int64, _ *api.NodeCursor, _ int32, includeNeighbors bool) (api.NodePage, error) {
			gotIncludeNeighbors = includeNeighbors
			return api.NodePage{Page: api.Page[api.NodeSummary]{Items: []api.NodeSummary{{ID: nodeID, NeighborIDs: []uuid.UUID{neighborID}}}}}, nil
		},
	}))
	req := httptest.NewRequest(http.MethodGet, "/nodes?neighbors=true", nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Errorf("expected 200, got %d", w.Code)
	}
	if !gotIncludeNeighbors {
		t.Error("expected neighbors=true query param to be passed through as includeNeighbors=true")
	}
	if !strings.Contains(w.Body.String(), "neighborIds") {
		t.Errorf("expected response body to include neighborIds, got %s", w.Body.String())
	}
}

func TestListNodes_NeighborsParam_InvalidValue(t *testing.T) {
	r := chi.NewRouter()
	r.Get("/nodes", listNodes(stubReader{}))
	req := httptest.NewRequest(http.MethodGet, "/nodes?neighbors=notabool", nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != http.StatusBadRequest {
		t.Errorf("expected 400, got %d", w.Code)
	}
}

func TestListNodes_NeighborsParam_BareFlagMeansTrue(t *testing.T) {
	var gotIncludeNeighbors bool
	r := chi.NewRouter()
	r.Get("/nodes", listNodes(stubReader{
		listNodes: func(_ context.Context, _ int16, _ []string, _, _, _ *bool, _ []byte, _, _, _ string, _ int64, _ *api.NodeCursor, _ int32, includeNeighbors bool) (api.NodePage, error) {
			gotIncludeNeighbors = includeNeighbors
			return api.NodePage{}, nil
		},
	}))
	req := httptest.NewRequest(http.MethodGet, "/nodes?neighbors", nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Errorf("expected 200, got %d", w.Code)
	}
	if !gotIncludeNeighbors {
		t.Error("expected bare ?neighbors (no value) to be treated as true")
	}
}

func TestListNodes_PubkeyPrefixParam_PassedThrough(t *testing.T) {
	var gotPubkeyPrefix string
	r := chi.NewRouter()
	r.Get("/nodes", listNodes(stubReader{
		listNodes: func(_ context.Context, _ int16, _ []string, _, _, _ *bool, _ []byte, pubkeyPrefix, _, _ string, _ int64, _ *api.NodeCursor, _ int32, _ bool) (api.NodePage, error) {
			gotPubkeyPrefix = pubkeyPrefix
			return api.NodePage{}, nil
		},
	}))
	req := httptest.NewRequest(http.MethodGet, "/nodes?pubkeyPrefix=AB12", nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Errorf("expected 200, got %d", w.Code)
	}
	if gotPubkeyPrefix != "ab12" {
		t.Errorf("expected pubkeyPrefix to be lowercased and passed through, got %q", gotPubkeyPrefix)
	}
}

func TestListNodes_PubkeyPrefixParam_InvalidHex(t *testing.T) {
	r := chi.NewRouter()
	r.Get("/nodes", listNodes(stubReader{}))
	req := httptest.NewRequest(http.MethodGet, "/nodes?pubkeyPrefix=zz", nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != http.StatusBadRequest {
		t.Errorf("expected 400, got %d", w.Code)
	}
}

func TestListNodes_PubkeyPrefixParam_RejectsWildcards(t *testing.T) {
	// isHexString should reject ILIKE wildcard characters, since pubkeyPrefix is matched as
	// raw text rather than decoded to bytes -- % or _ getting through would let a caller
	// widen the match pattern beyond a literal prefix.
	r := chi.NewRouter()
	r.Get("/nodes", listNodes(stubReader{}))
	req := httptest.NewRequest(http.MethodGet, "/nodes?pubkeyPrefix=ab%25", nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != http.StatusBadRequest {
		t.Errorf("expected 400, got %d", w.Code)
	}
}

func TestGetNode_OK(t *testing.T) {
	nodeID := uuid.MustParse("00000000-0000-0000-0000-000000000001")
	r := chi.NewRouter()
	r.Get("/nodes/{nodeId}", getNode(stubReader{
		getNode: func(_ context.Context, id uuid.UUID) (*api.Node, error) {
			return &api.Node{NodeSummary: api.NodeSummary{ID: id, LastSeen: 1792442625019}, FirstSeen: 1792442600000}, nil
		},
	}))
	req := httptest.NewRequest(http.MethodGet, "/nodes/"+nodeID.String(), nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Errorf("expected 200, got %d", w.Code)
	}
	if strings.Contains(w.Body.String(), `"meshmapper"`) {
		t.Error("meshmapper should be omitted when MeshMapper doesn't list the node")
	}
	// lastSeen moved into the embedded summary: detail still sends it once.
	if body := w.Body.String(); strings.Count(body, `"lastSeen":`) != 1 || !strings.Contains(body, `"lastSeen":1792442625019`) ||
		!strings.Contains(body, `"firstSeen":1792442600000`) {
		t.Errorf("node detail times: %s", body)
	}
}

func TestGetNode_MeshMapper(t *testing.T) {
	nodeID := uuid.MustParse("00000000-0000-0000-0000-000000000001")
	hw, checked := "RAK4631", int64(1791100000000)
	r := chi.NewRouter()
	r.Get("/nodes/{nodeId}", getNode(stubReader{
		getNode: func(_ context.Context, id uuid.UUID) (*api.Node, error) {
			return &api.Node{NodeSummary: api.NodeSummary{ID: id}, MeshMapper: &api.MeshMapperRepeater{
				IATA: "YOW", FetchedAt: 1791234600000, Site: api.MeshMapperSite{Hardware: &hw}, Carpeater: true,
				Admins: []string{}, Scopes: []api.MeshMapperScope{}, ScopesCheckedAt: &checked,
				DefaultScope: &api.MeshMapperDefaultScope{State: "none"},
			}}, nil
		},
	}))
	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/nodes/"+nodeID.String(), nil))
	want := `"meshmapper":{"iata":"YOW","fetchedAt":1791234600000,"site":{"hardware":"RAK4631"},"carpeater":true,` +
		`"admins":[],"scopes":[],"scopesCheckedAt":1791100000000,"defaultScope":{"state":"none"}}`
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), want) {
		t.Fatalf("status %d, body %s", w.Code, w.Body.String())
	}
}

func TestListNodeNeighbors_OK(t *testing.T) {
	nodeID := uuid.MustParse("00000000-0000-0000-0000-000000000001")
	r := chi.NewRouter()
	r.Get("/nodes/{nodeId}/neighbors", listNodeNeighbors(stubReader{
		getNodeNeighbors: func(_ context.Context, _ uuid.UUID) ([]api.NodeNeighbor, error) {
			return []api.NodeNeighbor{{ID: nodeID}}, nil
		},
	}))
	req := httptest.NewRequest(http.MethodGet, "/nodes/"+nodeID.String()+"/neighbors", nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Errorf("expected 200, got %d", w.Code)
	}
}

func TestListNodeNeighbors_InvalidUUID(t *testing.T) {
	r := chi.NewRouter()
	r.Get("/nodes/{nodeId}/neighbors", listNodeNeighbors(stubReader{}))
	req := httptest.NewRequest(http.MethodGet, "/nodes/not-a-uuid/neighbors", nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != http.StatusBadRequest {
		t.Errorf("expected 400, got %d", w.Code)
	}
}

func TestListNodeObservations_OK(t *testing.T) {
	nodeID := uuid.MustParse("00000000-0000-0000-0000-000000000001")
	r := chi.NewRouter()
	r.Get("/nodes/{nodeId}/observations", listNodeObservations(stubReader{
		listNodeObservations: func(_ context.Context, _ uuid.UUID, _ int64, _ int32) (api.Page[api.PacketObservationSummary], error) {
			return api.Page[api.PacketObservationSummary]{Items: []api.PacketObservationSummary{{ID: 1}}}, nil
		},
	}))
	req := httptest.NewRequest(http.MethodGet, "/nodes/"+nodeID.String()+"/observations", nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Errorf("expected 200, got %d", w.Code)
	}
}

func TestNodesCursorPrecedence(t *testing.T) {
	const valid = "v1:1792442625019123:0b7e2c4a-5f1d-4c3e-9a2b-8d6f1e0c3a57"
	var called bool
	var gotCursor int64
	var gotPage *api.NodeCursor
	next := "v1:1:0b7e2c4a-5f1d-4c3e-9a2b-8d6f1e0c3a57"
	reader := stubReader{
		listNodes: func(_ context.Context, _ int16, _ []string, _, _, _ *bool, _ []byte, _, _, _ string, cursor int64, pageCursor *api.NodeCursor, _ int32, _ bool) (api.NodePage, error) {
			called, gotCursor, gotPage = true, cursor, pageCursor
			return api.NodePage{Page: api.Page[api.NodeSummary]{Items: []api.NodeSummary{}}, NextPageCursor: &next}, nil
		},
	}
	serve := func(url string) *httptest.ResponseRecorder {
		called, gotCursor, gotPage = false, 0, nil
		r := chi.NewRouter()
		r.Get("/nodes", listNodes(reader))
		w := httptest.NewRecorder()
		r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, url, nil))
		return w
	}

	w := serve("/nodes?pageCursor=" + valid + "&cursor=1792442625000")
	if w.Code != http.StatusOK || !called || gotCursor != 1792442625000 || gotPage == nil || gotPage.String() != valid {
		t.Fatalf("both sent: status %d, cursor %d, pageCursor %v", w.Code, gotCursor, gotPage)
	}
	if !strings.Contains(w.Body.String(), `"nextPageCursor":"`+next+`"`) {
		t.Fatalf("body lacks nextPageCursor: %s", w.Body.String())
	}

	w = serve("/nodes?pageCursor=" + next)
	if w.Code != http.StatusOK || gotPage == nil || gotPage.LastSeen.UnixMicro() != 1 || gotPage.ID != uuid.MustParse("0b7e2c4a-5f1d-4c3e-9a2b-8d6f1e0c3a57") {
		t.Fatalf("v1:1:<uuid>: status %d, pageCursor %v", w.Code, gotPage)
	}

	for _, url := range []string{"/nodes?pageCursor=garbage", "/nodes?pageCursor=v1:1:ab01", "/nodes?pageCursor=garbage&region=bc"} {
		wantError(t, serve(url), http.StatusBadRequest, "invalid pageCursor")
		if called {
			t.Fatalf("%s: reader called", url)
		}
	}
	wantError(t, serve("/nodes?cursor=abc&pageCursor="+valid), http.StatusBadRequest, "cursor must be an integer")
}

func TestListNodes_Sort(t *testing.T) {
	var gotSort api.NodeSort
	var gotCursor *api.NodeSortCursor
	var defaultCalls int
	reader := stubReader{
		listNodes: func(_ context.Context, _ int16, _ []string, _, _, _ *bool, _ []byte, _, _, _ string, _ int64, _ *api.NodeCursor, _ int32, _ bool) (api.NodePage, error) {
			defaultCalls++
			return api.NodePage{}, nil
		},
		listNodesSorted: func(_ context.Context, _ int16, _ []string, _, _, _ *bool, _ []byte, _, _, _ string, sort api.NodeSort, cursor *api.NodeSortCursor, _ int32, _ bool) (api.NodePage, error) {
			gotSort, gotCursor = sort, cursor
			return api.NodePage{}, nil
		},
	}
	nameCursor := api.NodeSortCursor{Sort: api.NodeSort{By: "name", Descending: true}, Text: "Peak: 9", Seen: -5, ID: uuid.New()}
	seenCursor := api.NodeSortCursor{Sort: api.NodeSort{By: "lastSeen"}, Num: 1792442625019123, Seen: -1792442625019123, ID: uuid.New()}
	seenDesc := seenCursor
	seenDesc.Sort.Descending = true
	for _, tc := range []struct {
		query     string
		code      int
		body      string // a fragment of the response
		sorted    *api.NodeSort
		cursorSet bool
	}{
		{"", http.StatusOK, `"sort":"lastSeen","order":"desc"`, nil, false},
		{"sort=lastSeen&order=desc&cursor=5", http.StatusOK, `"sort":"lastSeen","order":"desc"`, nil, false},
		{"sort=name", http.StatusOK, `"sort":"name","order":"asc"`, &api.NodeSort{By: "name"}, false},
		{"sort=neighbors&order=desc", http.StatusOK, `"sort":"neighbors","order":"desc"`, &api.NodeSort{By: "neighbors", Descending: true}, false},
		{"sort=name&order=desc&pageCursor=" + nameCursor.String(), http.StatusOK, `"order":"desc"`, &nameCursor.Sort, true},
		{"sort=name&pageCursor=" + nameCursor.String(), http.StatusBadRequest, "pageCursor", nil, false}, // the cursor is for desc
		{"sort=type&order=desc&pageCursor=" + nameCursor.String(), http.StatusBadRequest, "pageCursor", nil, false},
		{"sort=name&pageCursor=v1:1:" + uuid.Nil.String(), http.StatusBadRequest, "pageCursor", nil, false}, // a last-seen cursor
		{"pageCursor=" + nameCursor.String(), http.StatusBadRequest, "pageCursor", nil, false},              // a sorted cursor without its sort
		{"sort=type&cursor=5", http.StatusBadRequest, "cursor", nil, false},
		{"sort=lastSeen&order=asc", http.StatusOK, `"sort":"lastSeen","order":"asc"`, &api.NodeSort{By: "lastSeen"}, false},
		{"order=asc", http.StatusOK, `"sort":"lastSeen","order":"asc"`, &api.NodeSort{By: "lastSeen"}, false}, // lastSeen is the default sort
		{"sort=lastSeen&order=asc&pageCursor=" + seenCursor.String(), http.StatusOK, `"order":"asc"`, &seenCursor.Sort, true},
		{"sort=lastSeen&order=asc&cursor=5", http.StatusBadRequest, "newest-first", nil, false},
		{"sort=lastSeen&order=asc&pageCursor=" + nameCursor.String(), http.StatusBadRequest, "pageCursor", nil, false},
		{"sort=lastSeen&order=asc&pageCursor=" + seenDesc.String(), http.StatusBadRequest, "pageCursor", nil, false},
		{"sort=lastSeen&order=asc&pageCursor=v1:1:" + uuid.Nil.String(), http.StatusBadRequest, "pageCursor", nil, false}, // a newest-first cursor
		{"sort=lastSeen&pageCursor=" + seenCursor.String(), http.StatusBadRequest, "pageCursor", nil, false},              // an oldest-first cursor on the default order
		{"sort=name&pageCursor=" + seenCursor.String(), http.StatusBadRequest, "pageCursor", nil, false},
		{"sort=radio", http.StatusBadRequest, "sort", nil, false},
		{"sort=name&order=up", http.StatusBadRequest, "order", nil, false},
	} {
		gotSort, gotCursor, defaultCalls = api.NodeSort{}, nil, 0
		w := httptest.NewRecorder()
		listNodes(reader).ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/nodes?"+tc.query, nil))
		if w.Code != tc.code || !strings.Contains(w.Body.String(), tc.body) {
			t.Fatalf("%s: %d %s, want %d with %q", tc.query, w.Code, w.Body.String(), tc.code, tc.body)
		}
		if tc.code != http.StatusOK {
			continue
		}
		if tc.sorted == nil {
			if defaultCalls != 1 {
				t.Fatalf("%s: default list not used", tc.query)
			}
			continue
		}
		if gotSort != *tc.sorted || (gotCursor != nil) != tc.cursorSet {
			t.Fatalf("%s: sort %+v cursor %+v", tc.query, gotSort, gotCursor)
		}
		if want := nameCursor; tc.cursorSet {
			if gotSort.By == "lastSeen" {
				want = seenCursor
			}
			if *gotCursor != want {
				t.Fatalf("%s: cursor %+v, want %+v", tc.query, *gotCursor, want)
			}
		}
	}
}

func TestGetNodeActivity_BadRequests(t *testing.T) {
	called := false
	r := chi.NewRouter()
	r.Get("/nodes/{nodeId}/activity", getNodeActivity(stubReader{
		getNodeActivity: func(_ context.Context, _ uuid.UUID, _ time.Duration) (*api.NodeActivity, error) {
			called = true
			return &api.NodeActivity{}, nil
		},
	}))
	const id = "00000000-0000-0000-0000-000000000001"
	for _, path := range []string{
		"/nodes/bad/activity",
		"/nodes/" + id + "/activity?range=week",
		"/nodes/" + id + "/activity?range=0h",
		"/nodes/" + id + "/activity?range=-1h",
		"/nodes/" + id + "/activity?range=721h",
	} {
		w := httptest.NewRecorder()
		r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
		if w.Code != http.StatusBadRequest {
			t.Errorf("%s: expected 400, got %d", path, w.Code)
		}
	}
	if called {
		t.Error("reader called for an invalid request")
	}
}

func TestGetNodeActivity_NotFound(t *testing.T) {
	r := chi.NewRouter()
	r.Get("/nodes/{nodeId}/activity", getNodeActivity(stubReader{
		getNodeActivity: func(_ context.Context, _ uuid.UUID, _ time.Duration) (*api.NodeActivity, error) {
			return nil, pgx.ErrNoRows
		},
	}))
	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/nodes/00000000-0000-0000-0000-000000000001/activity", nil))
	if w.Code != http.StatusNotFound || !strings.Contains(w.Body.String(), "node not found") {
		t.Fatalf("expected 404 node not found, got %d %s", w.Code, w.Body.String())
	}
}

func TestGetNodeActivity_ReaderError(t *testing.T) {
	r := chi.NewRouter()
	r.Get("/nodes/{nodeId}/activity", getNodeActivity(stubReader{
		getNodeActivity: func(_ context.Context, _ uuid.UUID, _ time.Duration) (*api.NodeActivity, error) {
			return nil, errors.New("boom")
		},
	}))
	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/nodes/00000000-0000-0000-0000-000000000001/activity", nil))
	if w.Code != http.StatusInternalServerError {
		t.Errorf("expected 500, got %d", w.Code)
	}
}

func TestGetNodeActivity_Shape(t *testing.T) {
	nodeID := uuid.MustParse("00000000-0000-0000-0000-000000000001")
	var windows []time.Duration
	full := true
	r := chi.NewRouter()
	r.Get("/nodes/{nodeId}/activity", getNodeActivity(stubReader{
		getNodeActivity: func(_ context.Context, id uuid.UUID, window time.Duration) (*api.NodeActivity, error) {
			if id != nodeID {
				t.Errorf("node id %s", id)
			}
			windows = append(windows, window)
			if !full {
				return &api.NodeActivity{WindowStart: 1, WindowEnd: 2, GeneratedAt: 3, Points: []api.NodeActivityPoint{}}, nil
			}
			snr, rssi, hop := 5.5, -90.25, 1.5
			rolled, raw := int64(7200000), int64(7200000)
			return &api.NodeActivity{
				WindowStart: 3600000, WindowEnd: 9000000, GeneratedAt: 9000001, RolledUntil: &rolled, RawFrom: &raw,
				Summary: api.NodeActivitySummary{Observations: 4, SNRAvg: &snr, RSSIAvg: &rssi, HopAvg: &hop},
				Points: []api.NodeActivityPoint{
					{T: 3600000, Observations: 3, SNRAvg: &snr, RSSIAvg: &rssi, HopAvg: &hop},
					{T: 7200000, Observations: 1},
				},
				Latest: &api.NodeActivityLatest{PacketHash: "ab01", HeardAt: 8999000},
			}, nil
		},
	}))
	get := func(query string) string {
		t.Helper()
		w := httptest.NewRecorder()
		r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/nodes/"+nodeID.String()+"/activity"+query, nil))
		if w.Code != http.StatusOK {
			t.Fatalf("expected 200, got %d %s", w.Code, w.Body.String())
		}
		return strings.TrimSpace(w.Body.String())
	}
	const want = `{"windowStart":3600000,"windowEnd":9000000,"generatedAt":9000001,"rolledUntil":7200000,"rawFrom":7200000,` +
		`"range":"168h","summary":{"observations":4,"snrAvg":5.5,"rssiAvg":-90.25,"hopAvg":1.5},` +
		`"points":[{"t":3600000,"observations":3,"snrAvg":5.5,"rssiAvg":-90.25,"hopAvg":1.5},` +
		`{"t":7200000,"observations":1,"snrAvg":null,"rssiAvg":null,"hopAvg":null}],` +
		`"latest":{"packetHash":"ab01","heardAt":8999000}}`
	if got := get("?range=168h"); got != want {
		t.Errorf("body\n%s\nwant\n%s", got, want)
	}
	full = false
	const wantEmpty = `{"windowStart":1,"windowEnd":2,"generatedAt":3,"range":"24h",` +
		`"summary":{"observations":0,"snrAvg":null,"rssiAvg":null,"hopAvg":null},"points":[],"latest":null}`
	if got := get(""); got != wantEmpty {
		t.Errorf("empty body\n%s\nwant\n%s", got, wantEmpty)
	}
	if len(windows) != 2 || windows[0] != 168*time.Hour || windows[1] != 24*time.Hour {
		t.Errorf("windows %v, want 168h then the 24h default", windows)
	}
}

func nodeTelemetryGet(t *testing.T, sr stubReader, query string) *httptest.ResponseRecorder {
	t.Helper()
	r := chi.NewRouter()
	r.Get("/nodes/{nodeId}/telemetry", getNodeTelemetry(sr))
	req := httptest.NewRequest(http.MethodGet, "/nodes/"+uuid.NewString()+"/telemetry"+query, nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	return w
}

func TestGetNodeTelemetry_Defaults(t *testing.T) {
	var since time.Time
	sr := stubReader{getNodeReadings: func(_ context.Context, _ uuid.UUID, s, _ time.Time, inc bool) ([]api.NodeReading, bool, int, error) {
		since = s
		if inc {
			t.Error("includeUntrusted set without include=untrusted")
		}
		return []api.NodeReading{{SampledAt: time.Now().Add(-time.Hour), Trusted: true, BatteryMV: ptrOf(int32(4100))}}, true, 3, nil
	}}
	w := nodeTelemetryGet(t, sr, "")
	if w.Code != http.StatusOK {
		t.Fatalf("status %d: %s", w.Code, w.Body)
	}
	var got api.NodeTelemetry
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if got.Range != "168h" || got.Interval != "6h" || !got.Polled || got.UntrustedReadings != 3 || len(got.Points) != 1 {
		t.Errorf("got %+v", got)
	}
	if d := time.Since(since); d < 168*time.Hour || d > 168*time.Hour+time.Minute {
		t.Errorf("since is %v ago, want 168h", d)
	}
}

func TestGetNodeTelemetry_CounterSpanInJSON(t *testing.T) {
	status := func(ago time.Duration, secs int64) api.NodeReading {
		return api.NodeReading{SampledAt: time.Now().Add(-ago), Method: "status", Trusted: true, UptimeSeconds: ptrOf(1_000_000 + secs),
			AirtimeTxSecs: ptrOf(secs / 20), AirtimeRxSecs: ptrOf(secs / 10), PacketsReceived: ptrOf(secs / 100),
			PacketsSent: ptrOf(secs / 360), ReceiveErrors: ptrOf(secs / 3600)}
	}
	serve := func(rs ...api.NodeReading) string {
		return nodeTelemetryGet(t, stubReader{getNodeReadings: func(context.Context, uuid.UUID, time.Time, time.Time, bool) ([]api.NodeReading, bool, int, error) {
			return rs, true, 0, nil
		}}, "?range=24h&interval=24h").Body.String()
	}
	// Both polls land in the same 24h bucket only if today has room, so read the span rather than count points.
	if body := serve(status(7*time.Hour, 0), status(time.Hour, 21600)); !strings.Contains(body, `"counterSpanSecs":21600`) {
		t.Errorf("status bucket: %s, want counterSpanSecs 21600", body)
	}
	body := serve(api.NodeReading{SampledAt: time.Now().Add(-time.Hour), Trusted: true, BatteryMV: ptrOf(int32(4100))})
	if strings.Contains(body, "counterSpanSecs") || strings.Contains(body, "airtimeRxSecs") {
		t.Errorf("telemetry-only bucket: %s, want no span or counters", body)
	}
}

func TestGetNodeTelemetry_AllowedParams(t *testing.T) {
	for _, rng := range []string{"24h", "72h", "168h", "720h"} {
		for _, iv := range []string{"1h", "6h", "24h"} {
			w := nodeTelemetryGet(t, stubReader{}, "?range="+rng+"&interval="+iv)
			var got api.NodeTelemetry
			if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &got) != nil || got.Range != rng || got.Interval != iv {
				t.Errorf("%s/%s: %d %s", rng, iv, w.Code, w.Body)
			}
		}
	}
}

func TestGetNodeTelemetry_DefaultInterval(t *testing.T) {
	for rng, want := range map[string]string{"24h": "1h", "72h": "1h", "168h": "6h", "720h": "24h"} {
		var got api.NodeTelemetry
		w := nodeTelemetryGet(t, stubReader{}, "?range="+rng)
		if json.Unmarshal(w.Body.Bytes(), &got) != nil || got.Interval != want {
			t.Errorf("range %s: interval %q, want %s", rng, got.Interval, want)
		}
	}
}

func TestGetNodeTelemetry_IncludeUntrusted(t *testing.T) {
	var inc bool
	sr := stubReader{getNodeReadings: func(_ context.Context, _ uuid.UUID, _, _ time.Time, i bool) ([]api.NodeReading, bool, int, error) {
		inc = i
		return nil, true, 0, nil
	}}
	if w := nodeTelemetryGet(t, sr, "?include=untrusted"); w.Code != http.StatusOK || !inc {
		t.Errorf("status %d, includeUntrusted %v", w.Code, inc)
	}
	if w := nodeTelemetryGet(t, sr, "?include=everything"); w.Code != http.StatusBadRequest {
		t.Errorf("bad include: status %d", w.Code)
	}
}

func TestGetNodeTelemetry_BadParams(t *testing.T) {
	for _, q := range []string{"?range=48h", "?range=71h", "?range=abc", "?interval=2h", "?interval=1d", "?range=24h&interval=7h"} {
		if w := nodeTelemetryGet(t, stubReader{}, q); w.Code != http.StatusBadRequest {
			t.Errorf("%s: status %d, want 400", q, w.Code)
		}
	}
	r := chi.NewRouter()
	r.Get("/nodes/{nodeId}/telemetry", getNodeTelemetry(stubReader{}))
	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/nodes/nope/telemetry", nil))
	if w.Code != http.StatusBadRequest {
		t.Errorf("bad id: status %d", w.Code)
	}
}

func TestGetNodeTelemetry_UnknownNode(t *testing.T) {
	sr := stubReader{getNodeReadings: func(context.Context, uuid.UUID, time.Time, time.Time, bool) ([]api.NodeReading, bool, int, error) {
		return nil, false, 0, pgx.ErrNoRows
	}}
	if w := nodeTelemetryGet(t, sr, ""); w.Code != http.StatusNotFound {
		t.Errorf("status %d, want 404", w.Code)
	}
}

func TestGetNodeTelemetry_NeverPolled(t *testing.T) {
	w := nodeTelemetryGet(t, stubReader{}, "")
	if w.Code != http.StatusOK {
		t.Fatalf("status %d", w.Code)
	}
	for _, want := range []string{`"polled":false`, `"points":[]`, `"untrustedReadings":0`} {
		if !strings.Contains(w.Body.String(), want) {
			t.Errorf("missing %s in %s", want, w.Body)
		}
	}
}

func TestGetNodeTelemetry_StoreError(t *testing.T) {
	sr := stubReader{getNodeReadings: func(context.Context, uuid.UUID, time.Time, time.Time, bool) ([]api.NodeReading, bool, int, error) {
		return nil, false, 0, errors.New("boom")
	}}
	if w := nodeTelemetryGet(t, sr, ""); w.Code != http.StatusInternalServerError {
		t.Errorf("status %d, want 500", w.Code)
	}
}

func ptrOf[T any](v T) *T { return &v }

func latestGet(t *testing.T, sr stubReader, polling bool, path string) *httptest.ResponseRecorder {
	t.Helper()
	m := chi.NewRouter()
	m.Mount("/nodes", NodesRouter(sr, polling))
	w := httptest.NewRecorder()
	m.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
	return w
}

func TestListLatestNodeReadings_Shape(t *testing.T) {
	id := uuid.New()
	bat, temp := int32(4080), float32(1.5)
	var gotSince time.Time
	var gotIATAs []string
	sr := stubReader{listLatestNodeReadings: func(_ context.Context, iatas []string, since time.Time) ([]api.NodeLatestReading, error) {
		gotSince, gotIATAs = since, iatas
		return []api.NodeLatestReading{{NodeID: id, SampledAt: 1794702630000, BatteryMV: &bat, TemperatureC: &temp}}, nil
	}}
	before := time.Now()
	w := latestGet(t, sr, true, "/nodes/telemetry/latest?iatas=yvr,YYJ")
	if w.Code != http.StatusOK {
		t.Fatalf("%d %s", w.Code, w.Body)
	}
	var got struct {
		GeneratedAt int64 `json:"generatedAt"`
		Items       []json.RawMessage
	}
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil || len(got.Items) != 1 {
		t.Fatal(err, w.Body)
	}
	if d := time.UnixMilli(got.GeneratedAt).Sub(before); d < -time.Second || d > time.Second {
		t.Errorf("generatedAt off by %v", d)
	}
	want := `{"nodeId":"` + id.String() + `","sampledAt":1794702630000,"batteryMv":4080,"temperatureC":1.5}`
	if string(got.Items[0]) != want {
		t.Errorf("item %s\nwant %s", got.Items[0], want)
	}
	if d := gotSince.Sub(before.Add(-168 * time.Hour)); d < -time.Second || d > time.Second {
		t.Errorf("since %v is not about 168h ago", gotSince)
	}
	if len(gotIATAs) != 2 || gotIATAs[0] != "YVR" || gotIATAs[1] != "YYJ" {
		t.Errorf("iatas %v", gotIATAs)
	}
}

func TestListLatestNodeReadings_EmptyIsArray(t *testing.T) {
	w := latestGet(t, stubReader{}, true, "/nodes/telemetry/latest")
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"items":[]`) {
		t.Fatalf("%d %s", w.Code, w.Body)
	}
}

func TestListLatestNodeReadings_PollingOff(t *testing.T) {
	called := false
	sr := stubReader{listLatestNodeReadings: func(context.Context, []string, time.Time) ([]api.NodeLatestReading, error) {
		called = true
		return nil, nil
	}}
	w := latestGet(t, sr, false, "/nodes/telemetry/latest")
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"items":[]`) || called {
		t.Fatalf("%d %s called=%v", w.Code, w.Body, called)
	}
}

func TestListLatestNodeReadings_ReaderError(t *testing.T) {
	sr := stubReader{listLatestNodeReadings: func(context.Context, []string, time.Time) ([]api.NodeLatestReading, error) {
		return nil, errors.New("boom")
	}}
	if w := latestGet(t, sr, true, "/nodes/telemetry/latest"); w.Code != http.StatusInternalServerError {
		t.Fatalf("%d %s", w.Code, w.Body)
	}
}

func TestNodesRouter_TelemetryPathsUnchanged(t *testing.T) {
	// The bare path still goes to /{nodeId}, which rejects a non-uuid id as before.
	if w := latestGet(t, stubReader{}, true, "/nodes/telemetry"); w.Code != http.StatusBadRequest || !strings.Contains(w.Body.String(), "invalid node ID") {
		t.Errorf("bare telemetry: %d %s", w.Code, w.Body)
	}
	if w := latestGet(t, stubReader{}, true, "/nodes/"+uuid.NewString()+"/telemetry"); w.Code != http.StatusOK {
		t.Errorf("node telemetry: %d %s", w.Code, w.Body)
	}
}

func TestGetNode_PollerFlags(t *testing.T) {
	r := chi.NewRouter()
	r.Get("/nodes/{nodeId}", getNode(stubReader{
		getNode: func(_ context.Context, id uuid.UUID) (*api.Node, error) {
			return &api.Node{NodeSummary: api.NodeSummary{ID: id, IsPoller: true, IsLocalPoller: true}}, nil
		},
	}))
	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/nodes/"+uuid.NewString(), nil))
	if body := w.Body.String(); w.Code != http.StatusOK || !strings.Contains(body, `"isPoller":true,"isForeignPoller":false,"isLocalPoller":true`) {
		t.Errorf("%d %s", w.Code, body)
	}
}

func TestListNodes_PollerParam(t *testing.T) {
	yes, no := true, false
	for _, tc := range []struct {
		query string
		want  *bool
	}{
		{"", nil},
		{"?poller=true", &yes},
		{"?poller=false", &no},
	} {
		for _, sorted := range []bool{false, true} {
			var got *bool
			called := false
			r := chi.NewRouter()
			r.Get("/nodes", listNodes(stubReader{
				listNodes: func(_ context.Context, _ int16, _ []string, _, _, poller *bool, _ []byte, _, _, _ string, _ int64, _ *api.NodeCursor, _ int32, _ bool) (api.NodePage, error) {
					got, called = poller, true
					return api.NodePage{}, nil
				},
				listNodesSorted: func(_ context.Context, _ int16, _ []string, _, _, poller *bool, _ []byte, _, _, _ string, _ api.NodeSort, _ *api.NodeSortCursor, _ int32, _ bool) (api.NodePage, error) {
					got, called = poller, true
					return api.NodePage{}, nil
				},
			}))
			url := "/nodes" + tc.query
			if sorted {
				url += map[bool]string{true: "&", false: "?"}[tc.query != ""] + "sort=name"
			}
			w := httptest.NewRecorder()
			r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, url, nil))
			if w.Code != http.StatusOK || !called {
				t.Fatalf("%s: status %d, called %v", url, w.Code, called)
			}
			if (got == nil) != (tc.want == nil) || (got != nil && *got != *tc.want) {
				t.Errorf("%s: poller = %v, want %v", url, got, tc.want)
			}
		}
	}
}

func TestListNodes_InvalidPoller(t *testing.T) {
	r := chi.NewRouter()
	r.Get("/nodes", listNodes(stubReader{}))
	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/nodes?poller=banana", nil))
	if w.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d", w.Code)
	}
	if !strings.Contains(w.Body.String(), "invalid poller value") {
		t.Errorf("body = %s", w.Body.String())
	}
}

func TestGetNodeReach(t *testing.T) {
	id := uuid.New()
	var got api.NodeReachQuery
	answer, fail := &api.NodeReach{Areas: []api.NodeReachArea{}}, error(nil)
	r := chi.NewRouter()
	r.Get("/nodes/{nodeId}/reach", getNodeReach(stubReader{
		getNodeReach: func(_ context.Context, q api.NodeReachQuery) (*api.NodeReach, error) {
			got = q
			return answer, fail
		},
	}))
	get := func(path string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
		return w
	}
	base := "/nodes/" + id.String() + "/reach"
	if w := get(base); w.Code != http.StatusOK || got.NodeID != id || got.Hours != 24 || got.MaxHops != 0 || !strings.Contains(w.Body.String(), `"areas":[]`) {
		t.Fatalf("%d %+v %s", w.Code, got, w.Body.String())
	}
	if get(base + "?hours=72&maxHops=3"); got.Hours != 72 || got.MaxHops != 3 {
		t.Errorf("%+v", got)
	}
	for _, bad := range []string{"/nodes/nope/reach", base + "?hours=0", base + "?hours=73", base + "?hours=x", base + "?maxHops=0", base + "?maxHops=64"} {
		if w := get(bad); w.Code != http.StatusBadRequest {
			t.Errorf("%q: %d", bad, w.Code)
		}
	}
	fail = api.ErrNodeWithoutPosition
	if w := get(base); w.Code != http.StatusUnprocessableEntity {
		t.Errorf("no position: %d", w.Code)
	}
	answer, fail = nil, nil
	if w := get(base); w.Code != http.StatusNotFound {
		t.Errorf("unknown node: %d", w.Code)
	}
}

const filteredNodesURL = "/nodes?iatas=ykf%2C%20YYZ&iata=YVR&typeName=repeater&name=Hill+Top&scope=%23on&neighbors&poller=true&limit=2000&cursor=123"

func TestListNodesCombinedFilters(t *testing.T) {
	called := false
	h := listNodes(stubReader{
		listNodes: func(_ context.Context, kind int16, iatas []string, _, _, poller *bool, _ []byte, _, name, scope string, cursor int64, _ *api.NodeCursor, limit int32, neighbors bool) (api.NodePage, error) {
			called = true
			if kind != 2 || strings.Join(iatas, ",") != "YKF,YYZ" || name != "Hill Top" || scope != "#on" {
				t.Errorf("unexpected filters: type %d, areas %v, name %q, scope %q", kind, iatas, name, scope)
			}
			if !neighbors || poller == nil || !*poller || cursor != 123 || limit != 2000 {
				t.Errorf("unexpected flags or page: neighbors %t, poller %v, cursor %d, limit %d", neighbors, poller, cursor, limit)
			}
			return api.NodePage{}, nil
		},
	})
	w := httptest.NewRecorder()
	h(w, httptest.NewRequest(http.MethodGet, filteredNodesURL, nil))
	if w.Code != http.StatusOK || !called {
		t.Fatalf("status %d, called %t", w.Code, called)
	}
}

func BenchmarkListNodesFiltered(b *testing.B) {
	h := listNodes(stubReader{
		listNodes: func(_ context.Context, _ int16, _ []string, _, _, _ *bool, _ []byte, _, _, _ string, _ int64, _ *api.NodeCursor, _ int32, _ bool) (api.NodePage, error) {
			return api.NodePage{}, nil
		},
	})
	req := httptest.NewRequest(http.MethodGet, filteredNodesURL, nil)
	b.ReportAllocs()
	for b.Loop() {
		w := httptest.NewRecorder()
		h(w, req)
		if w.Code != http.StatusOK {
			b.Fatalf("status %d", w.Code)
		}
	}
}
