// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package handlers

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/MeshCore-Beacon/beacon-server/internal/api"
	"github.com/go-chi/chi/v5"
)

// RoutesRouter mounts all /routes routes onto a subrouter.
//
// GET /routes          → listKnownRoutes
// GET /routes/search   → searchKnownRoutes
func RoutesRouter(reader api.Reader) http.Handler {
	r := chi.NewRouter()
	r.Get("/", listKnownRoutes(reader))
	r.Get("/carriers", listAreaCarriers(reader))
	r.Get("/crossings", analyzeCrossings(reader))
	r.Get("/cross", searchCrossIATARoutes(reader))
	r.Get("/search", searchKnownRoutes(reader))
	r.Get("/{iata}/{pathKey}/observations", getRouteEvidence(reader))
	return r
}

// listKnownRoutes godoc
//
//	@Summary		List known routes
//	@Description	Newest first. iatas filters by several IATA codes and takes precedence over the single iata, which
//	@Description	is matched exactly as given. With neither, every IATA's routes are listed.
//	@Tags			Routes
//	@Produce		json
//	@Param			iatas		query		string	false	"Comma-separated IATA codes (max 100)"
//	@Param			iata		query		string	false	"Single IATA code (when iatas is omitted)"
//	@Param			hopCount	query		int		false	"Filter by exact hop count"
//	@Param			cursor		query		int		false	"Epoch ms timestamp of last item for pagination"
//	@Param			cursorId	query		int		false	"id of the last item; with cursor, also returns later routes sharing that millisecond"
//	@Param			limit		query		int		false	"Max results (default 50); must be positive, values above 200 are clamped" minimum(1) maximum(200)
//	@Failure		400			{object}	handlers.APIError
//	@Success		200			{object}	[]api.KnownRoute
//	@Failure		500			{object}	handlers.APIError
//	@Failure		503			{object}	handlers.APIError	"The read took too long: retry after Retry-After seconds"
//	@Router			/routes [get]
func listKnownRoutes(reader api.Reader) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		iatas, err := knownRouteIATAs(r)
		if err != nil {
			respondError(w, http.StatusBadRequest, err.Error())
			return
		}
		var hopCount int32
		if v := r.URL.Query().Get("hopCount"); v != "" {
			h, err := strconv.ParseInt(v, 10, 32)
			if err != nil {
				respondError(w, http.StatusBadRequest, "hopCount must be an integer")
				return
			}
			hopCount = int32(h)
		}
		var cursor time.Time
		if v := r.URL.Query().Get("cursor"); v != "" {
			ms, err := strconv.ParseInt(v, 10, 64)
			if err != nil {
				respondError(w, http.StatusBadRequest, "cursor must be epoch milliseconds")
				return
			}
			cursor = time.UnixMilli(ms)
		}
		// cursorId breaks ties within the cursor's millisecond.
		var cursorID int64
		if v := r.URL.Query().Get("cursorId"); v != "" {
			id, err := strconv.ParseInt(v, 10, 64)
			if err != nil || id <= 0 {
				respondError(w, http.StatusBadRequest, "cursorId must be a positive integer")
				return
			}
			if cursor.IsZero() {
				respondError(w, http.StatusBadRequest, "cursorId requires cursor")
				return
			}
			cursorID = id
		}
		limit, err := parseLimit(r, 50)
		if err != nil {
			respondError(w, http.StatusBadRequest, err.Error())
			return
		}
		routes, err := reader.ListKnownRoutes(r.Context(), iatas, hopCount, cursor, cursorID, limit)
		if err != nil {
			respondReaderError(w, err, "internal server error")
			return
		}
		respond(w, http.StatusOK, routes)
	}
}

// knownRouteIATAs reads /routes' filter: iatas parsed like routeIATAs, else the single iata exactly as given (as
// before iatas existed), else nil for every IATA.
func knownRouteIATAs(r *http.Request) ([]string, error) {
	q := r.URL.Query()
	if q.Get("iatas") == "" {
		if iata := q.Get("iata"); iata != "" {
			return []string{iata}, nil
		}
		return nil, nil
	}
	iatas, err := routeIATAs(r)
	if err == nil && len(iatas) == 0 {
		err = fmt.Errorf("iatas must list 1-%d codes", maxRouteSearchIATAs)
	}
	return iatas, err
}

// maxRouteSearchIATAs bounds the iatas list; the searches themselves are bounded by row limits.
const maxRouteSearchIATAs = 100

// searchKnownRoutes godoc
//
//	@Summary		Search known routes by source and destination hash
//	@Description	Routes within one IATA that run from the source hash to the destination hash,
//	@Description	trimmed to that span. iatas is optional (omitted searches every IATA); the single
//	@Description	iata is still accepted. At most 500, shortest first.
//	@Tags			Routes
//	@Produce		json
//	@Param			iatas	query		string	false	"Comma-separated IATA codes to search (max 100)"
//	@Param			iata	query		string	false	"Single IATA code (when iatas is omitted)"
//	@Param			from	query		string	true	"Source node hash prefix (hex, 1-4 bytes)"
//	@Param			to		query		string	true	"Destination node hash prefix (hex, 1-4 bytes)"
//	@Success		200		{object}	[]api.KnownRoute
//	@Failure		400		{object}	handlers.APIError
//	@Failure		500		{object}	handlers.APIError
//	@Failure		503		{object}	handlers.APIError
//	@Router			/routes/search [get]
func searchKnownRoutes(reader api.Reader) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		iatas, iataErr := routeIATAs(r)
		from := strings.ToLower(r.URL.Query().Get("from"))
		to := strings.ToLower(r.URL.Query().Get("to"))
		if from == "" || to == "" {
			respondError(w, http.StatusBadRequest, "from and to are required")
			return
		}
		if !validHopHash(from) || !validHopHash(to) {
			respondError(w, http.StatusBadRequest, "from and to must be 1-4 bytes of hex")
			return
		}
		if iataErr != nil {
			respondError(w, http.StatusBadRequest, iataErr.Error())
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
		defer cancel()
		routes, err := reader.SearchKnownRoutes(ctx, iatas, from, to)
		if respondRouteSearchError(w, ctx, err) {
			return
		}
		respond(w, http.StatusOK, routes)
	}
}

// searchCrossIATARoutes godoc
//
//	@Summary		Search for routes that cross IATA boundaries
//	@Description	Pass iatas (comma-separated, optional; omitted searches every IATA) or the
//	@Description	single directed pair fromIata/toIata, not both.
//	@Tags			Routes
//	@Produce		json
//	@Param			fromHash	query		string	true	"Source node hash prefix (hex, 1-4 bytes)"
//	@Param			toHash		query		string	true	"Destination node hash prefix (hex, 1-4 bytes)"
//	@Param			iatas		query		string	false	"Comma-separated IATA codes to search (2-100)"
//	@Param			fromIata	query		string	false	"Source IATA code (with toIata)"
//	@Param			toIata		query		string	false	"Destination IATA code (with fromIata)"
//	@Success		200			{object}	[]api.CrossIATARoute
//	@Failure		400			{object}	handlers.APIError
//	@Failure		500			{object}	handlers.APIError
//	@Failure		503			{object}	handlers.APIError
//	@Router			/routes/cross [get]
func searchCrossIATARoutes(reader api.Reader) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		q, err := parseCrossRouteSearch(r)
		if err != nil {
			respondError(w, http.StatusBadRequest, err.Error())
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
		defer cancel()
		routes, err := reader.SearchCrossIATARoutes(ctx, q)
		if respondRouteSearchError(w, ctx, err) {
			return
		}
		if routes == nil {
			routes = []api.CrossIATARoute{}
		}
		respond(w, http.StatusOK, routes)
	}
}

func parseCrossRouteSearch(r *http.Request) (api.CrossRouteSearch, error) {
	v := r.URL.Query()
	q := api.CrossRouteSearch{
		FromHash: strings.ToLower(v.Get("fromHash")),
		ToHash:   strings.ToLower(v.Get("toHash")),
	}
	if q.FromHash == "" || q.ToHash == "" {
		return q, errors.New("fromHash and toHash are required")
	}
	if !validHopHash(q.FromHash) || !validHopHash(q.ToHash) {
		return q, errors.New("fromHash and toHash must be 1-4 bytes of hex")
	}
	fromIATA, toIATA := strings.ToUpper(v.Get("fromIata")), strings.ToUpper(v.Get("toIata"))
	if fromIATA != "" || toIATA != "" {
		if fromIATA == "" || toIATA == "" {
			return q, errors.New("fromIata and toIata must be given together")
		}
		if v.Has("iatas") {
			return q, errors.New("use iatas or fromIata/toIata, not both")
		}
		q.FromIATAs, q.ToIATAs = []string{fromIATA}, []string{toIATA}
		return q, nil
	}
	if !v.Has("iatas") {
		return q, nil
	}
	iatas, err := routeIATAs(r)
	if err != nil {
		return q, err
	}
	if len(iatas) < 2 {
		return q, fmt.Errorf("iatas must list 2-%d distinct codes", maxRouteSearchIATAs)
	}
	q.FromIATAs, q.ToIATAs = iatas, iatas
	return q, nil
}

const (
	carrierDefaultHours = 24
	carrierMaxHours     = 72
	carrierDefaultLimit = 15
	carrierMaxLimit     = 30
	carrierMaxAreas     = 10
)

// listAreaCarriers godoc
//
//	@Summary		Relays that carry traffic from one area to another
//	@Description	Ranks the relays on the paths of flood adverts sent on the "from" side and heard by
//	@Description	observers on the "to" side. A sender is on the "from" side when its position is nearer
//	@Description	to one of those areas than to any "to" area. It shows what carried traffic in the
//	@Description	window, not what would work if a relay failed.
//	@Tags			Routes
//	@Produce		json
//	@Param			fromIata	query		string	true	"IATA codes the traffic comes from, comma-separated (1-10)"
//	@Param			toIata		query		string	true	"IATA codes whose observers heard it, comma-separated (1-10)"
//	@Param			hours		query		int		false	"Hours to look back, 1-72 (default 24)"
//	@Param			limit		query		int		false	"Relays to return, 1-30 (default 15)"
//	@Success		200			{object}	api.AreaCarriers
//	@Failure		400			{object}	handlers.APIError
//	@Failure		500			{object}	handlers.APIError
//	@Failure		503			{object}	handlers.APIError
//	@Router			/routes/carriers [get]
func listAreaCarriers(reader api.Reader) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		q, err := parseAreaCarrierQuery(r)
		if err != nil {
			respondError(w, http.StatusBadRequest, err.Error())
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
		defer cancel()
		res, err := reader.ListAreaCarriers(ctx, q)
		switch {
		case err == nil:
		case errors.Is(err, api.ErrAreaWithoutPosition):
			respondError(w, http.StatusBadRequest, "every area needs a position on record")
			return
		case isQueryTimeout(err) || errors.Is(ctx.Err(), context.DeadlineExceeded):
			respondTimeout(w, "the search timed out; use fewer hours or fewer areas")
			return
		case errors.Is(err, context.Canceled):
			return
		default:
			respondReaderError(w, err, "internal server error")
			return
		}
		if res.Carriers == nil {
			res.Carriers = []api.AreaCarrier{}
		}
		respond(w, http.StatusOK, res)
	}
}

func parseAreaCarrierQuery(r *http.Request) (api.AreaCarrierQuery, error) {
	v := r.URL.Query()
	q := api.AreaCarrierQuery{Hours: carrierDefaultHours, Limit: carrierDefaultLimit}
	side := func(name string) ([]string, error) {
		var out []string
		seen := map[string]bool{}
		for _, part := range strings.Split(v.Get(name), ",") {
			c := strings.ToUpper(strings.TrimSpace(part))
			if c == "" || seen[c] {
				continue
			}
			if len(c) != 3 {
				return nil, fmt.Errorf("%s must be 3-letter codes", name)
			}
			seen[c] = true
			out = append(out, c)
		}
		if len(out) == 0 || len(out) > carrierMaxAreas {
			return nil, fmt.Errorf("%s must list 1-%d codes", name, carrierMaxAreas)
		}
		return out, nil
	}
	var err error
	if q.FromIATAs, err = side("fromIata"); err != nil {
		return q, err
	}
	if q.ToIATAs, err = side("toIata"); err != nil {
		return q, err
	}
	for _, f := range q.FromIATAs {
		for _, t := range q.ToIATAs {
			if f == t {
				return q, errors.New("an area cannot be on both sides")
			}
		}
	}
	for name, dst := range map[string]*int{"hours": &q.Hours, "limit": &q.Limit} {
		if raw := v.Get(name); raw != "" {
			n, err := strconv.Atoi(raw)
			if err != nil {
				return q, fmt.Errorf("%s must be a number", name)
			}
			*dst = n
		}
	}
	if q.Hours < 1 || q.Hours > carrierMaxHours {
		return q, fmt.Errorf("hours must be 1-%d", carrierMaxHours)
	}
	if q.Limit < 1 || q.Limit > carrierMaxLimit {
		return q, fmt.Errorf("limit must be 1-%d", carrierMaxLimit)
	}
	return q, nil
}

const (
	crossingDefaultHours = 24
	crossingMaxHours     = 72
	crossingMaxAreas     = 20
)

// analyzeCrossings godoc
//
//	@Summary		Repeaters that carry flood traffic between two groups of areas
//	@Description	Reads the newest flood packets heard on both sides (at most 2000) and walks the paths
//	@Description	recorded on the far side of each. A packet starts on the side that heard it with the
//	@Description	fewest hops. A hop is matched to a node only when its hash names exactly one node known
//	@Description	on either side and within 300 km of them, so only part of the hops (often about a third)
//	@Description	can be read: the answer shows the paths that could be seen, not all traffic. Counts are
//	@Description	per packet. Map links are straight lines between adjacent matched hops, not radio paths.
//	@Tags			Routes
//	@Produce		json
//	@Param			sideA	query		string	true	"IATA codes on one side, comma-separated (1-20)"
//	@Param			sideB	query		string	true	"IATA codes on the other side, comma-separated (1-20)"
//	@Param			hours	query		int		false	"Hours to look back, 1-72 (default 24)"
//	@Success		200		{object}	api.Crossings
//	@Failure		400		{object}	handlers.APIError
//	@Failure		422		{object}	handlers.APIError	"Too much traffic to read: use fewer hours or fewer areas"
//	@Failure		500		{object}	handlers.APIError
//	@Failure		503		{object}	handlers.APIError
//	@Router			/routes/crossings [get]
func analyzeCrossings(reader api.Reader) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		q, err := parseCrossingQuery(r)
		if err != nil {
			respondError(w, http.StatusBadRequest, err.Error())
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), analysisTimeout)
		defer cancel()
		res, err := reader.AnalyzeCrossings(ctx, q)
		if respondAnalysisError(w, ctx, err) {
			return
		}
		respond(w, http.StatusOK, res)
	}
}

// analysisTimeout bounds a crossing or reach analysis; it stays under the MCP call deadline.
const analysisTimeout = 20 * time.Second

// respondAnalysisError writes the response for a failed analysis and reports whether it did.
func respondAnalysisError(w http.ResponseWriter, ctx context.Context, err error) bool {
	switch {
	case err == nil:
		return false
	case errors.Is(err, api.ErrTooMuchTraffic):
		respondError(w, http.StatusUnprocessableEntity, err.Error())
	case errors.Is(err, api.ErrNodeWithoutPosition):
		respondError(w, http.StatusUnprocessableEntity, err.Error())
	case isQueryTimeout(err) || errors.Is(ctx.Err(), context.DeadlineExceeded):
		respondTimeout(w, "the analysis timed out; use fewer hours or fewer areas")
	case errors.Is(err, context.Canceled):
	default:
		respondReaderError(w, err, "internal server error")
	}
	return true
}

var crossingCode = regexp.MustCompile(`^[A-Z0-9]{3}$`)

func parseCrossingQuery(r *http.Request) (api.CrossingQuery, error) {
	v := r.URL.Query()
	q := api.CrossingQuery{Hours: crossingDefaultHours}
	side := func(name string) ([]string, error) {
		var out []string
		seen := map[string]bool{}
		for _, part := range strings.Split(v.Get(name), ",") {
			c := strings.ToUpper(strings.TrimSpace(part))
			if c == "" || seen[c] {
				continue
			}
			if !crossingCode.MatchString(c) {
				return nil, fmt.Errorf("%s must be 3-character IATA codes", name)
			}
			seen[c] = true
			out = append(out, c)
		}
		if len(out) == 0 || len(out) > crossingMaxAreas {
			return nil, fmt.Errorf("%s must list 1-%d codes", name, crossingMaxAreas)
		}
		sort.Strings(out)
		return out, nil
	}
	var err error
	if q.SideA, err = side("sideA"); err != nil {
		return q, err
	}
	if q.SideB, err = side("sideB"); err != nil {
		return q, err
	}
	for _, a := range q.SideA {
		for _, b := range q.SideB {
			if a == b {
				return q, errors.New("an area cannot be on both sides")
			}
		}
	}
	if raw := v.Get("hours"); raw != "" {
		if q.Hours, err = strconv.Atoi(raw); err != nil {
			return q, errors.New("hours must be a number")
		}
	}
	if q.Hours < 1 || q.Hours > crossingMaxHours {
		return q, fmt.Errorf("hours must be 1-%d", crossingMaxHours)
	}
	return q, nil
}

// respondRouteSearchError writes the response for a failed route search and reports whether it did.
func respondRouteSearchError(w http.ResponseWriter, ctx context.Context, err error) bool {
	switch {
	case err == nil:
		return false
	case errors.Is(err, api.ErrRouteSearchTooBroad):
		respondError(w, http.StatusBadRequest, err.Error())
	case isQueryTimeout(err) || errors.Is(ctx.Err(), context.DeadlineExceeded):
		respondTimeout(w, "route search timed out; use a longer hash or fewer iatas")
	case errors.Is(err, context.Canceled):
		// client went away; nothing to write
	default:
		respondReaderError(w, err, "internal server error")
	}
	return true
}

// routeIATAs dedupes the iatas (or iata) list, failing as soon as it passes the cap so a
// huge list costs no more than parsing it.
func routeIATAs(r *http.Request) ([]string, error) {
	var out []string
	seen := make(map[string]struct{})
	for _, c := range parseIATAs(r) {
		if len(c) != 3 {
			return nil, errors.New("iatas must be 3-letter codes")
		}
		if _, dup := seen[c]; dup {
			continue
		}
		if len(out) == maxRouteSearchIATAs {
			return nil, fmt.Errorf("iatas must list at most %d codes", maxRouteSearchIATAs)
		}
		seen[c] = struct{}{}
		out = append(out, c)
	}
	return out, nil
}

func validHopHash(h string) bool {
	if len(h) < 2 || len(h) > 8 {
		return false
	}
	_, err := hex.DecodeString(h)
	return err == nil
}
