// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

package handlers

import (
	"net/http"

	"github.com/MeshCore-Beacon/beacon-server/internal/api"
	"github.com/MeshCore-Beacon/beacon-server/internal/ingest"
	"github.com/go-chi/chi/v5"
)

// BrokerStatus is the response shape for a single MQTT broker.
type BrokerStatus struct {
	Name      string `json:"name"`
	Connected bool   `json:"connected"`
}

// BrokerSource is one broker observers were seen on. Behind a rebroadcaster these are the brokers messages first
// arrived on, not this server's own connections.
type BrokerSource struct {
	Name string `json:"name"`
}

// BrokersRouter mounts all /brokers routes onto a subrouter.
//
// GET  /brokers → listBrokers
// GET  /brokers/sources → listBrokerSources
//
// Note: broker configuration is managed via the server config
// file, not the API (v1). These endpoints are read-only.
func BrokersRouter(workers []*ingest.Worker, reader api.Reader) http.Handler {
	r := chi.NewRouter()
	r.Get("/", listBrokers(workers))
	r.Get("/sources", listBrokerSources(reader))
	return r
}

// listBrokerSources godoc
//
//	@Summary		List the brokers observers were seen on
//	@Description	Broker names any observer was seen on in the last 30 days, by name. Use them as the broker filter of the observer lists.
//	@Tags			Brokers
//	@Produce		json
//	@Success		200	{array}		handlers.BrokerSource
//	@Failure		500	{object}	handlers.APIError
//	@Router			/brokers/sources [get]
func listBrokerSources(reader api.Reader) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		names, err := reader.ListObserverBrokerNames(r.Context())
		if err != nil {
			respondError(w, http.StatusInternalServerError, "internal error")
			return
		}
		out := make([]BrokerSource, len(names))
		for i, n := range names {
			out[i] = BrokerSource{Name: n}
		}
		respond(w, http.StatusOK, out)
	}
}

// listBrokers godoc
//
//	@Summary	List all MQTT brokers and their connection status
//	@Tags		Brokers
//	@Produce	json
//	@Success	200	{array}	handlers.BrokerStatus
//	@Router		/brokers [get]
func listBrokers(workers []*ingest.Worker) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		brokers := make([]BrokerStatus, len(workers))
		for i, v := range workers {
			brokers[i] = BrokerStatus{
				Name:      v.BrokerName(),
				Connected: v.IsConnected(),
			}
		}
		respond(w, http.StatusOK, brokers)
	}
}
