// Copyright 2026 Beacon Contributors
// SPDX-License-Identifier: AGPL-3.0-or-later

// Package router wires all HTTP routes onto the Chi router and injects
// dependencies (hub, reader, ingest workers) into the handler closures.
// REST routes are mounted under /api/v1; its admin subtree requires a bearer key.
package router

import (
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"

	"github.com/MeshCore-Beacon/beacon-server/internal/api"
	"github.com/MeshCore-Beacon/beacon-server/internal/api/handlers"
	mw "github.com/MeshCore-Beacon/beacon-server/internal/api/middleware"
	"github.com/MeshCore-Beacon/beacon-server/internal/config"
	"github.com/MeshCore-Beacon/beacon-server/internal/guards"
	"github.com/MeshCore-Beacon/beacon-server/internal/hub"
	"github.com/MeshCore-Beacon/beacon-server/internal/ingest"
	"github.com/MeshCore-Beacon/beacon-server/internal/mcp"
	"github.com/MeshCore-Beacon/beacon-server/internal/ws"
	"github.com/MeshCore-Beacon/beacon-server/internal/wsticket"
	httpSwagger "github.com/swaggo/http-swagger"
)

// New builds and returns the top-level Chi router.
//
// Route shape:
//
//	/ws                → WebSocket (public in v1)
//	/api/guest-polling → observer firmware policy and owners (GET)
//	/api/guest-keys, /api/shared-guest/key → retired, 404
//	/api/v1/           → public group
//	  /info            → server info and minimum client versions
//	  /ws-ticket       → ticket that opens /ws without an Origin
//	  /packets         → packets subrouter
//	  /nodes           → nodes subrouter
//	  /brokers         → brokers subrouter
//	  /observers       → observers subrouter
//	  /channels        → channels subrouter
//	  /iatas           → iatas subrouter
//	  /regions         → regions subrouter
//	  /stats           → stats subrouter
//	  /auth, /me       → sign-in and profile (404 accounts_disabled unless accounts are on)
//
// Admin endpoints require a configured bearer key.
func New(h *hub.Hub, reader api.Reader, workers []*ingest.Worker, opts Options) http.Handler {
	r := chi.NewRouter()

	// ── CORS ─────────────────────────────────────────────────────────────────
	allowedOrigins := opts.CORS.AllowedOrigins
	if len(allowedOrigins) == 0 {
		allowedOrigins = []string{"*"}
	}
	allowedMethods := opts.CORS.AllowedMethods
	if len(allowedMethods) == 0 {
		allowedMethods = []string{"GET", "HEAD", "OPTIONS"}
	}
	allowedHeaders := opts.CORS.AllowedHeaders
	if len(allowedHeaders) == 0 {
		allowedHeaders = []string{"Accept", "Authorization", "Content-Type"}
	}
	maxAge := opts.CORS.MaxAge
	if maxAge == 0 {
		maxAge = 300
	}
	// Capture only values used by this router. Do not retain Config, credentials
	// or caller-owned slices in the admin response.
	adminConfig := api.AdminConfig{
		Auth: api.AdminAuthConfig{Configured: opts.Auth.APIKey != ""},
		CORS: api.AdminCORSConfig{
			AllowedOrigins:   append([]string{}, allowedOrigins...),
			AllowedMethods:   append([]string{}, allowedMethods...),
			AllowedHeaders:   append([]string{}, allowedHeaders...),
			AllowCredentials: opts.CORS.AllowCredentials,
			MaxAge:           maxAge,
		},
		Ingest: api.AdminIngestConfig{BrokerCount: len(workers)},
		Mobile: api.AdminMobileConfig{MinAppVersion: opts.MinAppVersion},
		Web:    api.AdminWebConfig{MinWebVersion: opts.MinWebVersion},
	}
	features := api.InfoFeatures{Polling: opts.PollingEnabled, Accounts: "off", TelemetryRequests: opts.TelemetryRequests, AtlasTelemetry: true, Sensors: true, AtlasPoller: true, Atlas7d: true, MapTelemetry: true, AppDeviceLabel: true}
	switch opts.AccountsMode {
	case "local":
		features.Accounts, features.Registration = "local", opts.RegistrationOpen
	case "portal":
		features.Accounts, features.PortalURL = "portal", opts.PortalURL
	}
	features.AlertChannels = api.InfoAlertChannels{Email: opts.AlertEmail, Push: opts.AlertPush}
	features.Alerts = opts.AlertEmail || opts.AlertPush
	if opts.AlertPush {
		features.Push = &api.InfoPush{Server: opts.PushServer, PushID: opts.PushID}
	}
	display := api.InfoDisplay{TemperatureUnit: "c", DistanceUnit: "metric"}
	if opts.TemperatureUnit != "" {
		display.TemperatureUnit = opts.TemperatureUnit
	}
	if opts.DistanceUnit != "" {
		display.DistanceUnit = opts.DistanceUnit
	}
	limits := api.InfoLimits{Atlas: 20}
	if opts.AtlasLimit > 0 {
		limits.Atlas = opts.AtlasLimit
	}
	info := api.Info{ServerVersion: opts.ServerVersion, Features: features, Display: display, Limits: limits}
	if opts.MinAppVersion != "" {
		info.MinAppVersion = &opts.MinAppVersion
	}
	if opts.MinWebVersion != "" {
		info.MinWebVersion = &opts.MinWebVersion
	}
	runtimeConfig := mw.NewRuntimeConfig(adminConfig, []string{"Retry-After"})
	if opts.Guards != nil {
		runtimeConfig.BindGuards(opts.Guards, api.AdminGuardsConfig{
			ObserveOnly: opts.Guards.ForceObserve(), Budget: "shadow", APIPlanLayout: opts.APIPlanLayout,
		})
	}
	r.Use(runtimeConfig.CORS)

	// ── Global middleware ────────────────────────────────────────────────────
	r.Use(middleware.RequestID)
	r.Use(mw.TrustedProxyIP(opts.Server.TrustedProxies))
	r.Use(mw.RequestLogger)
	r.Use(middleware.Recoverer)
	r.Use(middleware.CleanPath)
	r.Use(middleware.StripSlashes)

	// ── Swagger UI ──────────────────────────────────────────────────────────
	r.Get("/swagger", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/swagger/index.html", http.StatusMovedPermanently)
	})

	r.Get("/swagger/*", httpSwagger.Handler(
		httpSwagger.URL("/swagger/doc.json"),
	))

	// ── WebSocket ────────────────────────────────────────────────────────────
	tickets := wsticket.New()
	r.Get("/ws", ws.Handler(h, reader, ws.Limits{
		MaxConnsPerIP:        opts.MaxConnsPerIP,
		MaxConnectsPerMinute: opts.MaxConnectsPerMinute,
		SendBytesPerSecond:   opts.WSSendBytesPerSecond,
		SendBurstBytes:       opts.WSSendBurstBytes,
	}, ws.Access{AllowedOrigins: opts.WSAllowedOrigins, RequireOrigin: opts.WSRequireOrigin, Tickets: tickets}))

	// ── Observer firmware routes ─────────────────────────────────────────────
	// Literal paths the firmware calls, on every instance whatever the config. They sit outside
	// /api/v1 with their own limiter: 240/min covers well over a thousand devices behind one address.
	r.Group(func(r chi.Router) {
		r.Use(mw.RateLimit(config.ResolvedRateLimitConfig{Enabled: true, RequestsPerMinute: 240, Burst: 240}))
		r.Mount("/api/guest-polling", handlers.GuestPollingRouter(opts.GuestPolling))
	})
	// The push server checks this server's address here; it exists only while push is on.
	if opts.AlertPush && opts.PushID != "" && opts.PushSecret != "" {
		r.With(mw.RateLimitRoute(30, time.Minute)).Get("/.well-known/beacon-push", handlers.PushDomainCheck(opts.PushID, opts.PushSecret))
	}
	// The retired key routes always answer 404: they do no work and never read the body, so they need no limiter.
	r.Post("/api/guest-keys", handlers.GuestKeysGone())
	r.Get("/api/shared-guest/key", handlers.GuestKeysGone())

	// ── Public REST API (v1) ─────────────────────────────────────────────────
	r.Route("/api/v1", func(r chi.Router) {
		r.Use(mw.RateLimit(opts.RateLimit))
		r.Use(mw.LimitListParams)
		// Attaches the signed-in user, when there is one, for the /auth and /me routes.
		if opts.Accounts != nil && opts.AuthOptions.Enabled {
			r.Use(mw.UserAuth(opts.Accounts, handlers.SessionCookie))
		}
		// Public group — no authentication required. Guards run here only, after TrustedProxyIP,
		// so /ws and the admin subtree never carry guard state.
		r.Group(func(r chi.Router) {
			if opts.Guards != nil {
				r.Use(guards.Middleware(opts.Guards))
			}
			mountPublicReads(r, reader, workers, opts, info)
			r.Mount("/ws-ticket", handlers.WSTicketRouter(tickets))
			r.Mount("/auth", handlers.AuthRouter(opts.Accounts, opts.AuthOptions))
			r.Mount("/me", handlers.MeRouter(opts.Accounts, opts.AuthOptions, opts.MeMounts...))
		})

		// Protect the entire subtree, including its root and unknown paths.
		if opts.Advanced != nil {
			r.Mount("/advanced", opts.Advanced)
		}
		r.Mount("/admin", mw.BearerAuth(opts.Auth.APIKey, handlers.AdminRouter(runtimeConfig, opts.AdminRoutes)))
	})

	if opts.MCP.Enabled {
		r.Handle("/mcp", mcp.New(mcp.Options{
			Config: opts.MCP, Reads: publicReads(reader, workers, opts, info), Hub: h,
			ServerVersion: opts.ServerVersion, WebURL: opts.MCPWebURL,
		}))
	}

	return r
}

// mountPublicReads mounts the read-only routes anyone may call. MCP dispatches to the same set, so a
// route added here must also be classified in mcp.Catalog (TestPublicReadsAreClassified).
func mountPublicReads(r chi.Router, reader api.Reader, workers []*ingest.Worker, opts Options, info api.Info) {
	r.Mount("/packets", handlers.PacketsRouter(reader))
	r.Mount("/nodes", handlers.NodesRouter(reader, opts.PollingEnabled))
	r.Mount("/brokers", handlers.BrokersRouter(workers, reader))
	r.Mount("/entities", handlers.EntitiesRouter(reader))
	r.Mount("/observers", handlers.ObserversRouter(reader))
	r.Mount("/channels", handlers.ChannelsRouter(reader))
	r.Mount("/messages", handlers.MessagesRouter(reader))
	r.Mount("/iatas", handlers.IATAsRouter(reader))
	r.Mount("/regions", handlers.RegionsRouter(reader))
	r.Mount("/routes", handlers.RoutesRouter(reader))
	r.Mount("/scopes", handlers.ScopesRouter(reader, opts.Scopes))
	r.Mount("/stats", handlers.StatsRouter(reader, handlers.StatsOptions{Scopes: opts.Scopes, SeriesWindow: opts.RollupRetention}))
	r.Mount("/traces", handlers.TracesRouter(reader))
	r.Mount("/info", handlers.InfoRouter(info))
}

// publicReads is the handler MCP tools call in-process: the public reads with the same parameter
// limits and guards as REST, and none of the account, ticket or admin routes.
func publicReads(reader api.Reader, workers []*ingest.Worker, opts Options, info api.Info) chi.Router {
	r := chi.NewRouter()
	r.Route("/api/v1", func(r chi.Router) {
		r.Use(mw.LimitListParams)
		if opts.Guards != nil {
			r.Use(guards.Middleware(opts.Guards))
		}
		mountPublicReads(r, reader, workers, opts, info)
	})
	return r
}
