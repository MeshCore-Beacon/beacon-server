// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package handlers

import (
	"net/http"
	"strings"
	"unicode/utf8"

	"github.com/MeshCore-Beacon/beacon-server/internal/api"
	"github.com/go-chi/chi/v5"
)

// maxEntityQuery bounds the lookup text; names are far shorter and a public key is 64 characters.
const maxEntityQuery = 256

// EntitiesRouter mounts the entity lookup.
//
// GET  /entities → findEntities
func EntitiesRouter(reader api.Reader) http.Handler {
	r := chi.NewRouter()
	r.Get("/", findEntities(reader))
	return r
}

// findEntities godoc
//
//	@Summary		Find the nodes and observers an identifier could mean
//	@Description	Matches a UUID, a public key (or its first 6+ hex characters) or a name, ignoring case and repeated or outer spaces. Best match first: every exact match comes before any partial one, whatever the limit.
//	@Tags			Entities
//	@Produce		json
//	@Param			query		query		string	true	"UUID, name (partial is fine), public key or key prefix"
//	@Param			kind		query		string	false	"Only nodes or only observers; both when omitted"	Enums(node, observer)
//	@Param			iatas		query		string	false	"Nodes heard in, and observers registered in, any of these comma-separated IATA codes"
//	@Param			regionId	query		int		false	"Filter by region ID, expands to member IATAs"
//	@Param			region		query		string	false	"Filter by region slug, expands to member IATAs"
//	@Param			limit		query		int		false	"Max results (default 50); must be positive, values above 200 are clamped" minimum(1) maximum(200)
//	@Success		200			{object}	api.EntityMatches
//	@Failure		400			{object}	handlers.APIError
//	@Failure		500			{object}	handlers.APIError
//	@Failure		503			{object}	handlers.APIError	"The read took too long: retry after Retry-After seconds"
//	@Router			/entities [get]
func findEntities(reader api.Reader) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		params := r.URL.Query()
		q := api.EntityQuery{Text: strings.TrimSpace(params.Get("query")), Kind: params.Get("kind"), IATAs: parseIATAs(r)}
		if q.Text == "" || len(q.Text) > maxEntityQuery {
			respondError(w, http.StatusBadRequest, "query must be 1 to 256 characters")
			return
		}
		if strings.ContainsRune(q.Text, 0) || !utf8.ValidString(q.Text) { // PostgreSQL text holds neither
			respondError(w, http.StatusBadRequest, "query must be valid text")
			return
		}
		if q.Kind != "" && q.Kind != api.EntityNode && q.Kind != api.EntityObserver {
			respondError(w, http.StatusBadRequest, "kind must be node or observer")
			return
		}
		var err error
		if q.Limit, err = parseLimit(r, 50); err != nil {
			respondError(w, http.StatusBadRequest, err.Error())
			return
		}
		if id, slug := params.Get("regionId"), params.Get("region"); id != "" || slug != "" {
			members, err := resolveRegionIATAs(r.Context(), id, slug, reader)
			if err != nil {
				respondRegionError(w, err)
				return
			}
			q.IATAs = appendRegionIATAs(q.IATAs, members)
		}
		found, err := reader.FindEntities(r.Context(), q)
		if err != nil {
			respondReaderError(w, err, "internal server error")
			return
		}
		if found.Items == nil {
			found.Items = []api.EntityMatch{}
		}
		respond(w, http.StatusOK, found)
	}
}
