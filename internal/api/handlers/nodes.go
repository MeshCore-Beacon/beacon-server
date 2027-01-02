// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package handlers

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/MeshCore-Beacon/beacon-server/internal/api"
	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// NodesRouter mounts all /nodes routes onto a subrouter.
//
// GET  /nodes                       → listNodes
// GET  /nodes/telemetry/latest      → listLatestNodeReadings
// GET  /nodes/{nodeId}              → getNode
// GET  /nodes/{nodeId}/observations → listNodeObservations
// GET  /nodes/{nodeId}/activity     → getNodeActivity
// GET  /nodes/{nodeId}/telemetry    → getNodeTelemetry
// GET  /nodes/{nodeId}/polling      → getNodePolling
// GET  /nodes/{nodeId}/poller       → getNodePoller
//
// With pollingEnabled false the telemetry and polling routes answer as for a node nobody polls,
// without reading the readings or assignments.
func NodesRouter(reader api.Reader, pollingEnabled bool) http.Handler {
	r := chi.NewRouter()
	telemetryReader := reader
	if !pollingEnabled {
		telemetryReader = unpolledReader{reader}
	}
	r.Get("/", listNodes(reader))
	r.Get("/telemetry/latest", listLatestNodeReadings(telemetryReader))
	r.Route("/{nodeId}", func(r chi.Router) {
		r.Get("/", getNode(reader))
		r.Get("/observations", listNodeObservations(reader))
		r.Get("/activity", getNodeActivity(reader))
		r.Get("/telemetry", getNodeTelemetry(telemetryReader))
		r.Get("/polling", getNodePolling(telemetryReader))
		r.Get("/poller", getNodePoller(telemetryReader))
		r.Get("/neighbors", listNodeNeighbors(reader))
		r.Get("/reach", getNodeReach(reader))
	})
	return r
}

// unpolledReader answers the two polling reads as for a node with no readings. It still looks the
// node up, so an unknown node stays a 404.
type unpolledReader struct{ api.Reader }

func (u unpolledReader) exists(ctx context.Context, nodeID uuid.UUID) error {
	node, err := u.Reader.GetNode(ctx, nodeID)
	if err == nil && node == nil {
		return pgx.ErrNoRows
	}
	return err
}

func (u unpolledReader) GetNodeReadings(ctx context.Context, nodeID uuid.UUID, _, _ time.Time, _ bool) ([]api.NodeReading, bool, int, error) {
	return nil, false, 0, u.exists(ctx, nodeID)
}

func (u unpolledReader) ListLatestNodeReadings(context.Context, []string, time.Time) ([]api.NodeLatestReading, error) {
	return []api.NodeLatestReading{}, nil
}

func (u unpolledReader) GetNodePolling(ctx context.Context, nodeID uuid.UUID) (*api.NodePolling, error) {
	if err := u.exists(ctx, nodeID); err != nil {
		return nil, err
	}
	return &api.NodePolling{}, nil
}

func (u unpolledReader) GetNodePoller(ctx context.Context, nodeID uuid.UUID) (*api.NodePoller, error) {
	if err := u.exists(ctx, nodeID); err != nil {
		return nil, err
	}
	return &api.NodePoller{Targets: []api.NodePollerTarget{}, StrippingBrokers: []string{}}, nil
}

// latestReadingsWindow is how old a reading the latest readings route still returns.
const latestReadingsWindow = 7 * 24 * time.Hour

// listLatestNodeReadings godoc
//
//	@Summary	Latest battery and temperature of every polled node
//	@Tags		Nodes
//	@Produce	json
//	@Param		iata		query		string	false	"Filter by single IATA code (case-insensitive)"
//	@Param		iatas		query		string	false	"Filter by multiple IATA codes, comma-separated e.g. YVR,YYJ"
//	@Param		regionId	query		int		false	"Filter by region ID, expands to member IATAs"
//	@Param		region		query		string	false	"Filter by region slug, expands to member IATAs"
//	@Param		names		query		bool	false	"Include each node's name (true/false); omit for none"
//	@Success	200			{object}	api.NodeLatestReadings
//	@Failure	400			{object}	handlers.APIError
//	@Failure	500			{object}	handlers.APIError
//	@Failure	503			{object}	handlers.APIError	"The read took too long: retry after Retry-After seconds"
//	@Router		/nodes/telemetry/latest [get]
func listLatestNodeReadings(reader api.Reader) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		iatas := parseIATAs(r)
		if regionIDStr := r.URL.Query().Get("regionId"); regionIDStr != "" || r.URL.Query().Get("region") != "" {
			regionIATAs, err := resolveRegionIATAs(r.Context(), regionIDStr, r.URL.Query().Get("region"), reader)
			if err != nil {
				respondRegionError(w, err)
				return
			}
			iatas = appendRegionIATAs(iatas, regionIATAs)
		}
		now := time.Now()
		items, err := reader.ListLatestNodeReadings(r.Context(), iatas, now.Add(-latestReadingsWindow))
		if err != nil {
			respondReaderError(w, err, "internal server error")
			return
		}
		if items == nil {
			items = []api.NodeLatestReading{}
		}
		if v := r.URL.Query().Get("names"); v != "" {
			want, err := strconv.ParseBool(v)
			if err != nil {
				respondError(w, http.StatusBadRequest, "invalid names value")
				return
			}
			if want && len(items) > 0 {
				ids := make([]uuid.UUID, len(items))
				for i, item := range items {
					ids[i] = item.NodeID
				}
				nodes, err := reader.GetNodesByIDs(r.Context(), ids)
				if err != nil {
					respondReaderError(w, err, "internal server error")
					return
				}
				// The reader may hand out a cached slice; name a copy.
				items = slices.Clone(items)
				for i := range items {
					if node := nodes[items[i].NodeID]; node != nil {
						items[i].NodeName = node.Name
					}
				}
			}
		}
		respond(w, http.StatusOK, api.NodeLatestReadings{GeneratedAt: now.UnixMilli(), Items: items})
	}
}

// listNodes godoc
//
//	@Summary	List nodes
//	@Tags		Nodes
//	@Produce	json
//	@Param		type					query		int		false	"Node type integer (1=companion, 2=repeater, 3=room_server, 4=sensor)"
//	@Param		typeName				query		string	false	"Node type name (companion, repeater, room_server, sensor)"
//	@Param		iata			query		string	false	"Filter by single IATA code (case-insensitive)"
//	@Param		iatas			query		string	false	"Filter by multiple IATA codes, comma-separated e.g. YVR,YYJ"
//	@Param		regionId		query		int		false	"Filter by region ID, expands to member IATAs"
//	@Param		region			query		string	false	"Filter by region slug, expands to member IATAs"
//	@Param		name					query		string	false	"Partial case-insensitive name match"
//	@Param		scope	query		string	false	"Filter by transport scope name e.g. %23bc (URL-encoded #bc)"
//	@Param		pubkey					query		string	false	"Exact public key match (hex)"
//	@Param		pubkeyPrefix			query		string	false	"Partial public key match: hex prefix, case-insensitive"
//	@Param		supportsMultibytePaths	query		bool	false	"Filter by multibyte path support (true/false); omit for no filter"
//	@Param		supportsMultibyteTraces	query		bool	false	"Filter by multibyte trace support (true/false); omit for no filter"
//	@Param		poller	query		bool	false	"Filter by poller role, local pollers included (true/false); omit for no filter"
//	@Param		neighbors				query		bool	false	"Include each node's known neighbor IDs (neighborIds field). Bare ?neighbors or ?neighbors=true enables it; omit/false for none"
//	@Param		cursor					query		int		false	"last_seen epoch ms of last item for pagination"
//	@Param		pageCursor				query		string	false	"Opaque nextPageCursor from a previous response; keeps millisecond ties. Wins over cursor when both are sent"
//	@Param		sort					query		string	false	"Order: lastSeen (default), name, type or neighbors. Unnamed nodes come last in either name order; other ties go newest first, lastSeen ties by id. Page any order but lastSeen desc with pageCursor only"	Enums(lastSeen, name, type, neighbors)
//	@Param		order					query		string	false	"asc or desc. Defaults to asc, but to desc (newest first) for lastSeen; lastSeen asc lists the oldest heard first"	Enums(asc, desc)
//	@Param		limit					query		int		false	"Max results (default 50); must be positive, values above 2000 are clamped" minimum(1) maximum(2000)
//	@Success	200						{object}	api.NodePage
//	@Failure	400						{object}	handlers.APIError
//	@Failure	500						{object}	handlers.APIError
//	@Failure	503						{object}	handlers.APIError	"The read took too long: retry after Retry-After seconds"
//	@Router		/nodes [get]
func listNodes(reader api.Reader) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var nodeType int16
		if typeParam := r.URL.Query().Get("type"); typeParam != "" {
			t, err := strconv.ParseInt(typeParam, 10, 16)
			if err != nil {
				respondError(w, http.StatusBadRequest, "type must be an integer")
				return
			}
			nodeType = int16(t)
		} else if typeName := r.URL.Query().Get("typeName"); typeName != "" {
			nodeType = api.NodeTypeFromString(typeName)
		}
		limit, err := parseLimitUpTo(r, 50, maxNodeListLimit)
		if err != nil {
			respondError(w, http.StatusBadRequest, err.Error())
			return
		}
		var cursor int64
		if cursorParam := r.URL.Query().Get("cursor"); cursorParam != "" {
			c, err := strconv.ParseInt(cursorParam, 10, 64)
			if err != nil {
				respondError(w, http.StatusBadRequest, "cursor must be an integer")
				return
			}
			cursor = c
		}
		sort, sorted, err := parseNodeSort(r)
		if err != nil {
			respondError(w, http.StatusBadRequest, err.Error())
			return
		}
		var pageCursor *api.NodeCursor
		var sortCursor *api.NodeSortCursor
		if raw := r.URL.Query().Get("pageCursor"); raw != "" && sorted {
			sc, err := api.ParseNodeSortCursor(raw)
			if err != nil || sc.Sort != sort {
				respondError(w, http.StatusBadRequest, "invalid pageCursor for this sort")
				return
			}
			sortCursor = sc
		} else if raw != "" {
			pc, err := api.ParseNodeCursor(raw)
			if err != nil {
				respondError(w, http.StatusBadRequest, "invalid pageCursor")
				return
			}
			pageCursor = pc
		}
		if sorted && cursor != 0 {
			respondError(w, http.StatusBadRequest, "cursor works only with the default newest-first order; page with pageCursor")
			return
		}
		var pubkey []byte
		if pubkeyParam := strings.ToLower(r.URL.Query().Get("pubkey")); pubkeyParam != "" {
			b, err := hex.DecodeString(pubkeyParam)
			if err != nil {
				respondError(w, http.StatusBadRequest, "pubkey must be a valid hex string")
				return
			}
			pubkey = b
		}
		pubkeyPrefix := strings.ToLower(r.URL.Query().Get("pubkeyPrefix"))
		if pubkeyPrefix != "" && !isHexString(pubkeyPrefix) {
			respondError(w, http.StatusBadRequest, "pubkeyPrefix must be a hex string")
			return
		}
		iatas := parseIATAs(r)
		if regionIDStr := r.URL.Query().Get("regionId"); regionIDStr != "" || r.URL.Query().Get("region") != "" {
			regionIATAs, err := resolveRegionIATAs(r.Context(), regionIDStr, r.URL.Query().Get("region"), reader)
			if err != nil {
				respondRegionError(w, err)
				return
			}
			iatas = appendRegionIATAs(iatas, regionIATAs)
		}
		name := r.URL.Query().Get("name")
		scope := r.URL.Query().Get("scope")
		var supportsMultibytePaths *bool
		if v := r.URL.Query().Get("supportsMultibytePaths"); v != "" {
			b, err := strconv.ParseBool(v)
			if err != nil {
				respondError(w, http.StatusBadRequest, "invalid supportsMultibytePaths value")
				return
			}
			supportsMultibytePaths = &b
		}
		var supportsMultibyteTraces *bool
		if v := r.URL.Query().Get("supportsMultibyteTraces"); v != "" {
			b, err := strconv.ParseBool(v)
			if err != nil {
				respondError(w, http.StatusBadRequest, "invalid supportsMultibyteTraces value")
				return
			}
			supportsMultibyteTraces = &b
		}
		var poller *bool
		if v := r.URL.Query().Get("poller"); v != "" {
			b, err := strconv.ParseBool(v)
			if err != nil {
				respondError(w, http.StatusBadRequest, "invalid poller value")
				return
			}
			poller = &b
		}
		var includeNeighbors bool
		if vals, ok := r.URL.Query()["neighbors"]; ok {
			v := vals[0] // bare `?neighbors` (no `=`) parses as ""
			if v == "" {
				includeNeighbors = true
			} else {
				b, err := strconv.ParseBool(v)
				if err != nil {
					respondError(w, http.StatusBadRequest, "invalid neighbors value")
					return
				}
				includeNeighbors = b
			}
		}
		var nodes api.NodePage
		if sorted {
			nodes, err = reader.ListNodesSorted(r.Context(), nodeType, iatas, supportsMultibytePaths, supportsMultibyteTraces, poller, pubkey, pubkeyPrefix, name, scope, sort, sortCursor, limit, includeNeighbors)
			nodes.Sort, nodes.Order = sort.By, "asc"
			if sort.Descending {
				nodes.Order = "desc"
			}
		} else {
			nodes, err = reader.ListNodes(r.Context(), nodeType, iatas, supportsMultibytePaths, supportsMultibyteTraces, poller, pubkey, pubkeyPrefix, name, scope, cursor, pageCursor, limit, includeNeighbors)
			nodes.Sort, nodes.Order = "lastSeen", "desc"
		}
		if err != nil {
			respondReaderError(w, err, "internal server error")
			return
		}
		respond(w, http.StatusOK, nodes)
	}
}

// parseNodeSort reads sort and order; sorted is false for the default order, last seen newest first.
func parseNodeSort(r *http.Request) (sort api.NodeSort, sorted bool, err error) {
	by, order := r.URL.Query().Get("sort"), r.URL.Query().Get("order")
	if order != "" && order != "asc" && order != "desc" {
		return sort, false, errors.New("order must be asc or desc")
	}
	switch {
	case by == "" || by == api.NodeSortLastSeen:
		// Newest first stays on the legacy path so the numeric cursor keeps working.
		if order == "asc" {
			return api.NodeSort{By: api.NodeSortLastSeen}, true, nil
		}
		return sort, false, nil
	case api.ValidNodeSort(by):
		return api.NodeSort{By: by, Descending: order == "desc"}, true, nil
	default:
		return sort, false, errors.New("sort must be lastSeen, name, type or neighbors")
	}
}

// getNode godoc
//
//	@Summary	Get node detail
//	@Tags		Nodes
//	@Produce	json
//	@Param		nodeId	path		string	true	"Node UUID"
//	@Success	200		{object}	api.Node
//	@Failure	400		{object}	handlers.APIError
//	@Failure	404		{object}	handlers.APIError
//	@Failure	500		{object}	handlers.APIError
//	@Failure	503		{object}	handlers.APIError	"The read took too long: retry after Retry-After seconds"
//	@Router		/nodes/{nodeId} [get]
func getNode(reader api.Reader) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		nodeID, err := uuid.Parse(chi.URLParam(r, "nodeId"))
		if err != nil {
			respondError(w, http.StatusBadRequest, "invalid node ID")
			return
		}
		node, err := reader.GetNode(r.Context(), nodeID)
		switch {
		case errors.Is(err, pgx.ErrNoRows), err == nil && node == nil:
			respondError(w, http.StatusNotFound, "node not found")
			return
		case err != nil:
			respondReaderError(w, err, "internal server error")
			return
		}
		respond(w, http.StatusOK, node)
	}
}

// listNodeObservations godoc
//
//	@Summary		List packet observations originating from a node
//	@Description	Newest packet first (by first hearing), then that packet's newest observation; observation ids do not descend across packets.
//	@Tags			Nodes
//	@Produce		json
//	@Param			nodeId	path		string	true	"Node UUID"
//	@Param			cursor	query		int		false	"nextCursor of the previous page (its last observation ID). A cursor whose observation has been deleted returns an empty last page"
//	@Param			limit	query		int		false	"Max results (default 50); must be positive, values above 200 are clamped" minimum(1) maximum(200)
//	@Success		200		{object}	api.Page[api.PacketObservationSummary]
//	@Failure		400		{object}	handlers.APIError
//	@Failure		500		{object}	handlers.APIError
//	@Failure		503		{object}	handlers.APIError	"The read took too long: retry after Retry-After seconds"
//	@Router			/nodes/{nodeId}/observations [get]
func listNodeObservations(reader api.Reader) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		nodeID, err := uuid.Parse(chi.URLParam(r, "nodeId"))
		if err != nil {
			respondError(w, http.StatusBadRequest, "invalid node ID")
			return
		}
		var cursor int64
		if cursorParam := r.URL.Query().Get("cursor"); cursorParam != "" {
			c, err := strconv.ParseInt(cursorParam, 10, 64)
			if err != nil {
				respondError(w, http.StatusBadRequest, "cursor must be an integer")
				return
			}
			cursor = c
		}
		limit, err := parseLimit(r, 50)
		if err != nil {
			respondError(w, http.StatusBadRequest, err.Error())
			return
		}
		observations, err := reader.ListNodeObservations(r.Context(), nodeID, cursor, limit)
		if err != nil {
			respondReaderError(w, err, "internal server error")
			return
		}
		respond(w, http.StatusOK, observations)
	}
}

// getNodeActivity godoc
//
//	@Summary	Get hourly heard-activity for the packets a node originated
//	@Tags		Nodes
//	@Produce	json
//	@Param		nodeId	path		string	true	"Node UUID"
//	@Param		range	query		string	false	"Trailing hourly window as a Go duration, from 1h to 720h (default 24h)"
//	@Param		exact	query		bool	false	"Cover the whole range instead of starting at its first whole hour, and count distinct packets. The first point can then start before windowStart"
//	@Success	200		{object}	api.NodeActivity
//	@Failure	400		{object}	handlers.APIError
//	@Failure	404		{object}	handlers.APIError
//	@Failure	500		{object}	handlers.APIError
//	@Failure	503		{object}	handlers.APIError	"The read took too long: retry after Retry-After seconds"
//	@Router		/nodes/{nodeId}/activity [get]
func getNodeActivity(reader api.Reader) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		nodeID, err := uuid.Parse(chi.URLParam(r, "nodeId"))
		if err != nil {
			respondError(w, http.StatusBadRequest, "invalid node ID")
			return
		}
		rangeParam := r.URL.Query().Get("range")
		if rangeParam == "" {
			rangeParam = "24h"
		}
		window, err := time.ParseDuration(rangeParam)
		if err != nil || window < time.Hour || window > 720*time.Hour {
			respondError(w, http.StatusBadRequest, "invalid range, use a duration from 1h to 720h e.g. 24h, 168h, 720h")
			return
		}
		read := reader.GetNodeActivity
		if v := r.URL.Query().Get("exact"); v != "" {
			exact, err := strconv.ParseBool(v)
			if err != nil {
				respondError(w, http.StatusBadRequest, "invalid exact value")
				return
			}
			if exact {
				read = reader.GetNodeActivityExact
			}
		}
		activity, err := read(r.Context(), nodeID, window)
		switch {
		case errors.Is(err, pgx.ErrNoRows), err == nil && activity == nil:
			respondError(w, http.StatusNotFound, "node not found")
			return
		case err != nil:
			respondReaderError(w, err, "internal server error")
			return
		}
		activity.Range = rangeParam
		respond(w, http.StatusOK, activity)
	}
}

// listNodeNeighbors godoc
//
//	@Summary	List neighbors for a node
//	@Tags		Nodes
//	@Produce	json
//	@Param		nodeId	path		string	true	"Node UUID"
//	@Success	200		{object}	[]api.NodeNeighbor
//	@Failure	400		{object}	handlers.APIError
//	@Failure	500		{object}	handlers.APIError
//	@Failure	503		{object}	handlers.APIError	"The read took too long: retry after Retry-After seconds"
//	@Router		/nodes/{nodeId}/neighbors [get]
func listNodeNeighbors(reader api.Reader) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		nodeID, err := uuid.Parse(chi.URLParam(r, "nodeId"))
		if err != nil {
			respondError(w, http.StatusBadRequest, "invalid node ID")
			return
		}
		neighbors, err := reader.GetNodeNeighbors(r.Context(), nodeID)
		if err != nil {
			respondReaderError(w, err, "internal server error")
			return
		}
		respond(w, http.StatusOK, neighbors)
	}
}

const (
	reachDefaultHours = 24
	reachMaxHours     = 72
	reachMaxHops      = 63
)

// getNodeReach godoc
//
//	@Summary		Where packets that started through a repeater were heard
//	@Description	Counts flood packets whose first hop is this node: the first hash on a heard path is
//	@Description	the node's own, at a hash size where no other relay within 300 km shares it. For those
//	@Description	packets it reports the areas and observers that heard them, after how many hops (the
//	@Description	node itself is hop 1), and the farthest placed observer in each compass direction. It
//	@Description	shows where such packets were heard, not everything the node can reach; distances are
//	@Description	straight lines to observers.
//	@Tags			Nodes
//	@Produce		json
//	@Param			nodeId	path		string	true	"Node UUID"
//	@Param			hours	query		int		false	"Hours to look back, 1-72 (default 24)"
//	@Param			maxHops	query		int		false	"Only count hearings at up to this many hops, 1-63"
//	@Success		200		{object}	api.NodeReach
//	@Failure		400		{object}	handlers.APIError
//	@Failure		404		{object}	handlers.APIError
//	@Failure		422		{object}	handlers.APIError	"The node has no position, or there is too much traffic to read"
//	@Failure		500		{object}	handlers.APIError
//	@Failure		503		{object}	handlers.APIError
//	@Router			/nodes/{nodeId}/reach [get]
func getNodeReach(reader api.Reader) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		nodeID, err := uuid.Parse(chi.URLParam(r, "nodeId"))
		if err != nil {
			respondError(w, http.StatusBadRequest, "invalid node ID")
			return
		}
		q := api.NodeReachQuery{NodeID: nodeID, Hours: reachDefaultHours}
		v := r.URL.Query()
		if raw := v.Get("hours"); raw != "" {
			if q.Hours, err = strconv.Atoi(raw); err != nil || q.Hours < 1 || q.Hours > reachMaxHours {
				respondError(w, http.StatusBadRequest, fmt.Sprintf("hours must be 1-%d", reachMaxHours))
				return
			}
		}
		if raw := v.Get("maxHops"); raw != "" {
			if q.MaxHops, err = strconv.Atoi(raw); err != nil || q.MaxHops < 1 || q.MaxHops > reachMaxHops {
				respondError(w, http.StatusBadRequest, fmt.Sprintf("maxHops must be 1-%d", reachMaxHops))
				return
			}
		}
		ctx, cancel := context.WithTimeout(r.Context(), analysisTimeout)
		defer cancel()
		res, err := reader.GetNodeReach(ctx, q)
		if respondAnalysisError(w, ctx, err) {
			return
		}
		if res == nil {
			respondError(w, http.StatusNotFound, "node not found")
			return
		}
		respond(w, http.StatusOK, res)
	}
}

// isHexString reports whether s consists only of hex digits (any case). Used to validate
// pubkeyPrefix, which is matched as text (not decoded to bytes, since a prefix can be an odd
// number of nibbles) directly against a SQL ILIKE pattern -- restricting the charset to hex
// digits keeps that safe from ILIKE wildcard injection (%, _) as a side effect.
func isHexString(s string) bool {
	for _, c := range s {
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')) {
			return false
		}
	}
	return true
}

// nodeTelemetryRanges maps each allowed range to its default bucket size.
var nodeTelemetryRanges = map[string]string{"24h": "1h", "72h": "1h", "168h": "6h", "720h": "24h"}

var nodeTelemetryIntervals = map[string]time.Duration{"1h": time.Hour, "6h": 6 * time.Hour, "24h": 24 * time.Hour}

// getNodeTelemetry godoc
//
//	@Summary		Get a polled node's telemetry history
//	@Description	Repeater readings bucketed into UTC windows. Counters are increments within the bucket, uptimeSeconds is the bucket maximum, the rest are averages; a field is omitted when no reading in the bucket carried it. Untrusted readings are left out unless include=untrusted, and counted in untrustedReadings. polled is true when the node has any reading at all. Answers as for an unpolled node when polling is off.
//	@Tags			Nodes
//	@Produce		json
//	@Param			nodeId		path		string	true	"Node UUID"
//	@Param			range		query		string	false	"Window: 24h, 72h, 168h (default) or 720h"	Enums(24h, 72h, 168h, 720h)
//	@Param			interval	query		string	false	"Bucket size: 1h, 6h or 24h. Defaults to 1h for 24h and 72h, 6h for 168h, 24h for 720h"	Enums(1h, 6h, 24h)
//	@Param			include		query		string	false	"untrusted to include readings from observers without advert evidence for the node"	Enums(untrusted)
//	@Success		200			{object}	api.NodeTelemetry
//	@Failure		400			{object}	handlers.APIError
//	@Failure		404			{object}	handlers.APIError
//	@Failure		500			{object}	handlers.APIError
//	@Failure		503			{object}	handlers.APIError	"The read took too long: retry after Retry-After seconds"
//	@Router			/nodes/{nodeId}/telemetry [get]
func getNodeTelemetry(reader api.Reader) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		nodeID, err := uuid.Parse(chi.URLParam(r, "nodeId"))
		if err != nil {
			respondError(w, http.StatusBadRequest, "invalid node ID")
			return
		}
		q := r.URL.Query()
		rangeParam := q.Get("range")
		if rangeParam == "" {
			rangeParam = "168h"
		}
		defaultInterval, ok := nodeTelemetryRanges[rangeParam]
		if !ok {
			respondError(w, http.StatusBadRequest, "invalid range, use 24h, 72h, 168h or 720h")
			return
		}
		intervalParam := q.Get("interval")
		if intervalParam == "" {
			intervalParam = defaultInterval
		}
		size, ok := nodeTelemetryIntervals[intervalParam]
		if !ok {
			respondError(w, http.StatusBadRequest, "invalid interval, use 1h, 6h or 24h")
			return
		}
		include := q.Get("include")
		if include != "" && include != "untrusted" {
			respondError(w, http.StatusBadRequest, "invalid include, use untrusted")
			return
		}
		window, _ := time.ParseDuration(rangeParam)
		since := time.Now().Add(-window)
		readings, polled, untrusted, err := reader.GetNodeReadings(r.Context(), nodeID, since, time.Time{}, include == "untrusted")
		if errors.Is(err, pgx.ErrNoRows) {
			respondError(w, http.StatusNotFound, "node not found")
			return
		}
		if err != nil {
			respondReaderError(w, err, "internal server error")
			return
		}
		respond(w, http.StatusOK, api.NodeTelemetry{
			Range:             rangeParam,
			Interval:          intervalParam,
			Polled:            polled,
			UntrustedReadings: untrusted,
			Foreign:           api.ForeignShare(readings, since),
			Points:            api.BucketNodeReadings(readings, since, size),
		})
	}
}

// getNodePolling godoc
//
//	@Summary		Get who polls a node
//	@Description	The observer assigned to poll the node (null when nobody is), its standbys in rank order, and the time of the newest trusted reading. polled is true when the node has any reading at all. Answers as for an unpolled node when polling is off.
//	@Tags			Nodes
//	@Produce		json
//	@Param			nodeId	path		string	true	"Node UUID"
//	@Success		200		{object}	api.NodePolling
//	@Failure		400		{object}	handlers.APIError
//	@Failure		404		{object}	handlers.APIError
//	@Failure		500		{object}	handlers.APIError
//	@Failure		503		{object}	handlers.APIError	"The read took too long: retry after Retry-After seconds"
//	@Router			/nodes/{nodeId}/polling [get]
func getNodePolling(reader api.Reader) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		nodeID, err := uuid.Parse(chi.URLParam(r, "nodeId"))
		if err != nil {
			respondError(w, http.StatusBadRequest, "invalid node ID")
			return
		}
		out, err := reader.GetNodePolling(r.Context(), nodeID)
		if errors.Is(err, pgx.ErrNoRows) {
			respondError(w, http.StatusNotFound, "node not found")
			return
		}
		if err != nil {
			respondReaderError(w, err, "internal server error")
			return
		}
		if out == nil {
			respondError(w, http.StatusNotFound, "node not found")
			return
		}
		if out.Foreign == nil {
			out.Foreign = []api.NodePollingForeign{}
		}
		if out.Standbys == nil {
			out.Standbys = []api.NodePollingObserver{}
		}
		respond(w, http.StatusOK, out)
	}
}

// getNodePoller godoc
//
//	@Summary		Get what a node polls
//	@Description	For a node that is an observer with a polling claim: its newest claim with slot usage, the readings it delivered in the last 24 hours, and one row per repeater the claim names, assigned ones first by rank. An expired claim is still returned with live false while it is stored. claim is null when the node has no claim or polling is off; targets is then empty, unless the observer sent readings without a claim in the last 24 hours (a local poller), in which case it lists up to 32 repeaters those readings were for, newest reading first, all unassigned. signalMissing and strippingBrokers say whether the MQTT brokers that deliver this observer's packets strip their RSSI and SNR, over the last 24 hours; both are false and empty when polling is off.
//	@Tags			Nodes
//	@Produce		json
//	@Param			nodeId	path		string	true	"Node UUID"
//	@Success		200		{object}	api.NodePoller
//	@Failure		400		{object}	handlers.APIError
//	@Failure		404		{object}	handlers.APIError
//	@Failure		500		{object}	handlers.APIError
//	@Failure		503		{object}	handlers.APIError	"The read took too long: retry after Retry-After seconds"
//	@Router			/nodes/{nodeId}/poller [get]
func getNodePoller(reader api.Reader) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		nodeID, err := uuid.Parse(chi.URLParam(r, "nodeId"))
		if err != nil {
			respondError(w, http.StatusBadRequest, "invalid node ID")
			return
		}
		out, err := reader.GetNodePoller(r.Context(), nodeID)
		if errors.Is(err, pgx.ErrNoRows) {
			respondError(w, http.StatusNotFound, "node not found")
			return
		}
		if err != nil {
			respondReaderError(w, err, "internal server error")
			return
		}
		if out == nil {
			respondError(w, http.StatusNotFound, "node not found")
			return
		}
		if out.Targets == nil {
			out.Targets = []api.NodePollerTarget{}
		}
		if out.StrippingBrokers == nil {
			out.StrippingBrokers = []string{}
		}
		respond(w, http.StatusOK, out)
	}
}
