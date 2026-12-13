// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package advanced

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/MeshCore-Beacon/beacon-server/internal/api/middleware"
	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5"
)

// Export requires a credential dedicated to the read-only statistics scope.
func (e Engine) Export(token, admin string) http.Handler {
	if !e.Config.Enabled || !e.Config.Export || len(token) < 32 || token == admin || strings.ContainsAny(token, " ,\r\n\t") {
		return nil
	}
	r := chi.NewRouter()
	r.Get("/capabilities", e.capabilities)
	r.Get("/changes", e.changes)
	r.Get("/batches/{cursor}", e.batch)
	return middleware.BearerAuth(token, r)
}

type Availability struct {
	Dimensions []string `json:"dimensions"`
	family
	State    string     `json:"state"`
	Earliest *time.Time `json:"earliest_start"`
	Latest   *time.Time `json:"last_sealed_end"`
	Count    int        `json:"sealed_windows"`
	Reason   string     `json:"reason,omitempty"`
}
type Capabilities struct {
	Schema           int            `json:"schema"`
	Clock            string         `json:"clock"`
	RetentionSeconds int64          `json:"retention_seconds"`
	SpanEdges        []int          `json:"span_edges_s"`
	Rules            []string       `json:"rule_ids"`
	Estimate         int            `json:"missing_request_ms"`
	Installation     string         `json:"installation"`
	Definition       string         `json:"definition"`
	Families         []Availability `json:"families"`
	Bases            []string       `json:"bases"`
	Labels           bool           `json:"public_labels"`
	Expired          int64          `json:"expired_through"`
}
type Manifest struct {
	Installation string            `json:"installation"`
	Batches      []json.RawMessage `json:"batches" swaggertype:"array,object"`
	Next         int64             `json:"next_cursor"`
}
type Page struct {
	Cursor int64           `json:"cursor"`
	Page   int             `json:"page"`
	Pages  int             `json:"pages"`
	Rows   json.RawMessage `json:"rows" swaggertype:"array,object"`
}

func respond(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}
func failure(w http.ResponseWriter, status int) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	respond(w, map[string]any{"error": map[string]string{"message": http.StatusText(status)}})
}
func (e Engine) identity(ctx context.Context) (string, int64, error) {
	var id string
	var floor int64
	err := e.Pool.QueryRow(ctx, "SELECT installation::text,expired FROM advanced_installation").Scan(&id, &floor)
	return id, floor, err
}

var dimensions = map[string][]string{
	"capture":    {"observer", "site", "pt", "rt", "depth", "width", "validity"},
	"core":       {"observer", "site", "pt", "node", "scope", "depth", "width"},
	"telemetry":  {"observer", "cadence"},
	"geography":  {"site", "origin", "destination", "pt", "rt", "hour", "regions"},
	"paths":      {"site", "pt", "rt", "bytes", "hops", "relays", "band", "diversity"},
	"load":       {"site", "pt", "rt", "hops", "hash_bytes"},
	"modes":      {"site", "pt", "rt", "hops", "hash_bytes"},
	"direct":     {"assigned", "kind", "bin"},
	"pairs":      {"assigned", "src", "dst"},
	"traffic":    {"assigned", "src", "dst", "channel", "rule", "node", "pt", "rt", "site"},
	"timing":     {"assigned", "src", "dst", "hour", "minute", "elapsed_minute", "rounded_s"},
	"comparison": {"rule", "rt", "subtype", "measured", "collision", "response_only"},
	"adverts":    {"node", "node_type", "dominant"},
	"candidates": {"assigned", "src", "dst", "site", "side"},
}

// @Summary List sealed advanced statistics windows and collection status
// @Tags Advanced
// @Security StatisticsKey
// @Success 200 {object} Capabilities
// @Failure 401 {object} map[string]any
// @Failure 503 {object} map[string]any
// @Router /advanced/capabilities [get]
func (e Engine) capabilities(w http.ResponseWriter, r *http.Request) {
	id, floor, err := e.identity(r.Context())
	if err != nil {
		failure(w, 503)
		return
	}
	c := Capabilities{Schema: 1, Clock: "UTC", RetentionSeconds: int64(e.Config.Retention.Seconds()), SpanEdges: []int{0, 1, 2, 5, 10, 30, 60},
		Installation: id, Definition: e.version(), Bases: []string{"world", "hearing", "origin", "assigned"}, Labels: e.Config.Labels, Expired: floor, Rules: []string{}, Estimate: e.Config.EstimateMS}
	for _, rule := range e.Config.Rules {
		c.Rules = append(c.Rules, rule.ID)
	}
	rows, err := e.Pool.Query(r.Context(), `SELECT family,min(finish),max(finish),count(*) FROM advanced_jobs
 WHERE definition=$1 AND finish>$2 GROUP BY family`, c.Definition, time.Now().Add(-e.Config.Retention))
	if err != nil {
		failure(w, 503)
		return
	}
	defer rows.Close()
	found := map[string]Availability{}
	for rows.Next() {
		var a Availability
		if err = rows.Scan(&a.Name, &a.Earliest, &a.Latest, &a.Count); err != nil {
			failure(w, 503)
			return
		}
		found[a.Name] = a
	}
	if rows.Err() != nil {
		failure(w, 503)
		return
	}
	enabled := map[string]bool{}
	for _, f := range e.families() {
		enabled[f.Name] = true
	}
	e.Config.Packets = true
	e.Config.Paths = true
	e.Config.Requests = true
	e.Config.Comparisons = true
	for _, f := range e.families() {
		a := found[f.Name]
		a.family = f
		a.Dimensions = dimensions[f.Name]
		switch {
		case !enabled[f.Name]:
			a.State = "disabled"
		case a.Count == 0:
			a.State = "warming"
			a.Reason = "no sealed window with intact inputs"
		default:
			start := a.Earliest.UTC().Add(-time.Duration(f.Hours) * time.Hour)
			a.Earliest = &start
			end := a.Latest.UTC()
			a.Latest = &end
			a.State = "complete"
			step := time.Hour
			if f.Hours > 1 {
				step = 24 * time.Hour
			}
			if int(a.Latest.Sub(start.Add(time.Duration(f.Hours)*time.Hour))/step)+1 != a.Count {
				a.State = "partial"
				a.Reason = "gaps in sealed windows"
			}
		}
		c.Families = append(c.Families, a)
	}
	respond(w, c)
}

// @Summary Read current batch revisions in cursor order
// @Tags Advanced
// @Security StatisticsKey
// @Param after query integer false "Exclusive cursor"
// @Param from query string false "Inclusive batch end (RFC3339)"
// @Param until query string false "Exclusive batch end (RFC3339)"
// @Success 200 {object} Manifest
// @Failure 400,401,410,503 {object} map[string]any
// @Router /advanced/changes [get]
func (e Engine) changes(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	var after int64
	var err error
	if q.Has("after") {
		after, err = strconv.ParseInt(q.Get("after"), 10, 64)
	}
	if err != nil || after < 0 {
		failure(w, 400)
		return
	}
	id, floor, err := e.identity(r.Context())
	if err != nil {
		failure(w, 503)
		return
	}
	cutoff := time.Now().Add(-e.Config.Retention)
	from, until := cutoff, time.Now().Add(time.Hour)
	if q.Has("from") || q.Has("until") {
		var a, b error
		from, a = time.Parse(time.RFC3339, q.Get("from"))
		until, b = time.Parse(time.RFC3339, q.Get("until"))
		if a != nil || b != nil || !until.After(from) || until.Sub(from) > 7*24*time.Hour {
			failure(w, 400)
			return
		}
		if !from.After(cutoff) {
			failure(w, 410)
			return
		}
	} else if after < floor {
		failure(w, 410)
		return
	}
	m, err := e.list(r.Context(), id, after, from, until)
	if err != nil {
		failure(w, 503)
		return
	}
	respond(w, m)
}

// ListRange exposes the same manifest to local consumers without an HTTP loopback.
func (e Engine) ListRange(ctx context.Context, after int64, from, until time.Time) (Manifest, error) {
	if !e.Config.Enabled || after < 0 || !until.After(from) || until.Sub(from) > 7*24*time.Hour || !from.After(time.Now().Add(-e.Config.Retention)) {
		return Manifest{}, pgx.ErrNoRows
	}
	id, _, err := e.identity(ctx)
	if err != nil {
		return Manifest{}, err
	}
	return e.list(ctx, id, after, from, until)
}

func (e Engine) list(ctx context.Context, id string, after int64, from, until time.Time) (Manifest, error) {
	rows, err := e.Pool.Query(ctx, `SELECT cursor_id,jsonb_build_object('cursor',cursor_id,'family',family,
 'definition',definition,'start',to_char(start_at AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS"Z"'),
 'end',to_char(finish AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS"Z"'),'basis',basis,'region',region,'revision',revision,
 'checksum',checksum,'rows',rows_n,'pages',greatest(1,(rows_n+199)/200),'state','complete','quality',CASE
 WHEN family='core' THEN 'hourly sets and stored precision'
 WHEN family='telemetry' THEN 'sample coverage only'
 WHEN family='timing' THEN 'left censored at warmup start'
 WHEN family='paths' THEN 'validated paths and measured airtime only for costs'
 WHEN family='geography' THEN 'inferred origins'
 ELSE 'see row denominators' END)
 FROM advanced_batches WHERE definition=$1 AND cursor_id>$2 AND finish>=$3 AND finish<$4 ORDER BY cursor_id LIMIT 100`, e.version(), after, from, until)
	if err != nil {
		return Manifest{}, err
	}
	defer rows.Close()
	m := Manifest{id, []json.RawMessage{}, after}
	for rows.Next() {
		var data json.RawMessage
		if err = rows.Scan(&m.Next, &data); err != nil {
			return Manifest{}, err
		}
		m.Batches = append(m.Batches, data)
	}
	if err = rows.Err(); err != nil {
		return Manifest{}, err
	}
	return m, nil
}

// ReadPage also serves local dashboard readers. A cursor identifies one immutable revision.
func (e Engine) ReadPage(ctx context.Context, cursor int64, page int) (Page, error) {
	p := Page{Cursor: cursor, Page: page}
	if !e.Config.Enabled {
		return p, pgx.ErrNoRows
	}
	err := e.Pool.QueryRow(ctx, `SELECT greatest(1,(rows_n+199)/200),coalesce(data,'[]'::jsonb)
 FROM advanced_batches LEFT JOIN advanced_pages USING(cursor_id) WHERE cursor_id=$1 AND definition=$2
 AND finish>$3 AND (page=$4 OR (rows_n=0 AND $4=0))`, cursor, e.version(), time.Now().Add(-e.Config.Retention), page).Scan(&p.Pages, &p.Rows)
	return p, err
}

// @Summary Read one page of an immutable aggregate revision
// @Tags Advanced
// @Security StatisticsKey
// @Param cursor path integer true "Batch cursor"
// @Param page query integer false "Zero-based page"
// @Success 200 {object} Page
// @Failure 400,401,410,503 {object} map[string]any
// @Router /advanced/batches/{cursor} [get]
func (e Engine) batch(w http.ResponseWriter, r *http.Request) {
	cursor, err := strconv.ParseInt(chi.URLParam(r, "cursor"), 10, 64)
	if err != nil || cursor < 1 {
		failure(w, 400)
		return
	}
	var page int64
	if r.URL.Query().Has("page") {
		page, err = strconv.ParseInt(r.URL.Query().Get("page"), 10, 32)
	}
	if err != nil || page < 0 {
		failure(w, 400)
		return
	}
	p, err := e.ReadPage(r.Context(), cursor, int(page))
	if errors.Is(err, pgx.ErrNoRows) {
		failure(w, 410)
		return
	}
	if err != nil {
		failure(w, 503)
		return
	}
	respond(w, p)
}
