package http

import (
	"log/slog"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/go-chi/cors"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riandyrn/otelchi"
	otelchimetric "github.com/riandyrn/otelchi/metric"

	"github.com/claudioed/order-management/internal/application/usecases"
	"github.com/claudioed/order-management/internal/domain/order"
	"github.com/claudioed/order-management/internal/domain/shared"
)

// statusKey is the JSON field every liveness/readiness/report ping answers with.
const statusKey = "status"

// DefaultServiceName labels this service in logs when the caller does not
// supply one.
const DefaultServiceName = "order-management"

// healthzPath is the kubelet's liveness probe path. The routers below exclude
// it from otelchi spans and the otelchimetric RED histogram: probes fire every
// few seconds per pod and would otherwise dominate traces and dashboards.
const healthzPath = "/healthz"

// Server holds every use case the HTTP adapter depends on.
type Server struct {
	ReceiveOrder    *usecases.ReceiveOrder
	RetryAllocation *usecases.RetryAllocation
	ReleaseHeld     *usecases.ReleaseHeldOrder
	CancelOrder     *usecases.CancelOrder
	GetOrder        *usecases.GetOrder
	// CapacityConstraints annotates order responses with the published
	// warehouse-planning shortage windows their promise overlaps (ADR 0031).
	// Optional: nil (every pre-existing caller/test, and any deployment with
	// no planned-capacity read model) means no annotation.
	CapacityConstraints *usecases.OrderCapacityConstraints
	// PlannedCapacity backs GET /planned-capacity (ADR 0031). Optional: nil
	// leaves the route unregistered (404), as before.
	PlannedCapacity *usecases.GetPlannedCapacity
	// IdempotencyPool, when non-nil, wires RequireIdempotencyKey onto
	// every POST route (POST /orders, POST /orders/{id}/releases and
	// POST /orders/{id}/allocation-retries; see idempotency.go). A nil pool
	// means "no
	// transactional Postgres backing wired" (in-memory dev/test
	// configuration) — the idempotency middleware needs a real
	// pgxpool.Pool to begin its own transaction, so it is simply not
	// applied in that case, exactly this codebase's existing convention
	// for every other optional Postgres-backed capability (UnitOfWork,
	// the outbox relay).
	IdempotencyPool *pgxpool.Pool
	// Readiness backs GET /readyz (ADR-0025 §graceful shutdown). A nil
	// Readiness (the zero value, and every pre-existing caller/test)
	// means /readyz always reports ready — see Readiness's own doc
	// comment.
	Readiness *Readiness
}

// NewRouter builds the chi router for every endpoint in CLAUDE.md's REST
// API. A nil logger defaults to slog.Default(); an empty serviceName
// defaults to DefaultServiceName.
//
// Every route, including every mutating one, is reachable with no
// Authorization header: the fleet-wide REST/MCP static-bearer auth layer
// has been removed (see the ADR recorded alongside this change).
//
// Middleware order matters here: otelchi runs before RequestLogger so the
// request context already carries a span by the time a line is logged,
// and otelchimetric's duration histogram is wired right after it, mirroring
// inventory-storage's NewRouter and the fleet-standard-metrics ADR's Tier 1
// HTTP RED requirement exactly. WithChiRoutes resolves the route pattern up
// front, so spans/metrics are labeled "/orders/{id}" rather than one
// distinct series per order id.
func NewRouter(s *Server, logger *slog.Logger, serviceName string) http.Handler {
	if logger == nil {
		logger = slog.Default()
	}
	if serviceName == "" {
		serviceName = DefaultServiceName
	}

	r := chi.NewRouter()
	r.Use(middleware.RequestID)
	// Probe endpoints (/healthz) fire every few seconds per pod; excluding them
	// from otelchi spans and the otelchimetric RED histogram keeps dashboards and
	// traces free of health-check noise.
	r.Use(otelchi.Middleware(serviceName, otelchi.WithChiRoutes(r),
		otelchi.WithFilter(func(r *http.Request) bool { return r.URL.Path != healthzPath })))
	// Emits http.server.request.duration (seconds) per OTel HTTP semantic
	// conventions; no hand-rolled histogram needed.
	requestDuration := otelchimetric.NewServerRequestDuration(otelchimetric.NewBaseConfig(serviceName))
	r.Use(func(next http.Handler) http.Handler {
		instrumented := requestDuration(next)
		return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			if req.URL.Path == healthzPath {
				next.ServeHTTP(w, req)
				return
			}
			instrumented.ServeHTTP(w, req)
		})
	})
	r.Use(RequestLogger(logger))
	r.Use(middleware.Recoverer, corsMiddleware())

	r.Get("/healthz", s.handleHealthz)
	r.Get("/readyz", s.handleReadyz)

	// Every POST route is route-scoped (r.With, not r.Use) behind
	// RequireIdempotencyKey (REST API guideline 2.1, 2.6): a lost response
	// and a client retry must never apply a command twice. DELETE
	// /orders/{id} is idempotent by method and takes no middleware.
	// IdempotencyPool nil (in-memory dev/test configuration, no
	// transactional Postgres backing) skips the middleware entirely,
	// mirroring every other optional Postgres-backed capability's nil
	// convention in this repo.
	keyed := r.With()
	if s.IdempotencyPool != nil {
		keyed = r.With(RequireIdempotencyKey(s.IdempotencyPool))
	}
	keyed.Post("/orders", s.handleReceiveOrder)
	r.Get("/orders/{id}", s.handleGetOrder)
	keyed.Post("/orders/{id}/allocation-retries", s.handleRetryAllocation)
	keyed.Post("/orders/{id}/releases", s.handleReleaseHeldOrder)
	r.Delete("/orders/{id}", s.handleCancelOrder)
	if s.PlannedCapacity != nil {
		r.Get("/planned-capacity", s.handleGetPlannedCapacity)
	}

	return r
}

func (s *Server) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{statusKey: "ok"})
}

func (s *Server) handleReceiveOrder(w http.ResponseWriter, r *http.Request) {
	var req receiveOrderRequest
	if !decodeJSON(w, r, &req) {
		return
	}
	if len(req.Lines) == 0 {
		writeError(w, r, order.ErrNoLines)
		return
	}

	lines := make([]usecases.NewLine, 0, len(req.Lines))
	for _, l := range req.Lines {
		sku, err := shared.NewSKU(l.SKU)
		if err != nil {
			writeError(w, r, err)
			return
		}
		// PathId is never caller-supplied on this public intake DTO — see
		// receiveOrderLineRequest's doc comment. Leave it empty here so
		// ReceiveOrder's PathPolicy resolves it as a real domain policy
		// decision (and validates the result against the live
		// process-path catalogue) instead of this adapter pre-baking a
		// default before the use case ever sees the line.
		lines = append(lines, usecases.NewLine{
			SKU: sku, Quantity: l.Quantity, GiftWrap: l.GiftWrap,
		})
	}

	releaseOnAllocation := true
	if req.ReleaseOnAllocation != nil {
		releaseOnAllocation = *req.ReleaseOnAllocation
	}
	site, err := fulfillmentSiteFromRequest(req.FulfillmentSiteID)
	if err != nil {
		writeError(w, r, err)
		return
	}
	o, err := s.ReceiveOrder.ExecuteWithSite(r.Context(), lines, req.AllowPartialShipment, releaseOnAllocation, req.RequiredShipBy, site)
	if err != nil {
		writeError(w, r, err)
		return
	}

	w.Header().Set("Location", "/orders/"+o.ID().String())
	writeJSON(w, http.StatusCreated, s.orderResponse(r.Context(), o))
}

// fulfillmentSiteFromRequest validates the optional caller-assigned site
// (ADR 0044). Absent => nil (unchanged behaviour); present but malformed
// => shared.ErrInvalidFulfillmentSiteID, a 400.
func fulfillmentSiteFromRequest(raw *string) (*shared.FulfillmentSiteID, error) {
	if raw == nil {
		return nil, nil
	}
	site, err := shared.NewFulfillmentSiteID(*raw)
	if err != nil {
		return nil, err
	}
	return &site, nil
}

func (s *Server) handleGetOrder(w http.ResponseWriter, r *http.Request) {
	id, ok := orderIDParam(w, r)
	if !ok {
		return
	}
	o, err := s.GetOrder.Execute(r.Context(), id)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, s.orderResponse(r.Context(), o))
}

func (s *Server) handleRetryAllocation(w http.ResponseWriter, r *http.Request) {
	id, ok := orderIDParam(w, r)
	if !ok {
		return
	}
	o, err := s.RetryAllocation.Execute(r.Context(), id)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, s.orderResponse(r.Context(), o))
}

// handleReleaseHeldOrder commits an order held at intake
// (releaseOnAllocation=false) to the floor. Idempotent: releasing an
// already-released order returns 200, because the caller may be retrying
// a lost response and must not be punished for it (ADR 0020 §1).
func (s *Server) handleReleaseHeldOrder(w http.ResponseWriter, r *http.Request) {
	id, ok := orderIDParam(w, r)
	if !ok {
		return
	}
	o, err := s.ReleaseHeld.Execute(r.Context(), id)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, s.orderResponse(r.Context(), o))
}

func (s *Server) handleCancelOrder(w http.ResponseWriter, r *http.Request) {
	id, ok := orderIDParam(w, r)
	if !ok {
		return
	}
	if _, err := s.CancelOrder.Execute(r.Context(), id); err != nil {
		writeError(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// handleGetPlannedCapacity serves the local planned-capacity read model for
// one site: GET /planned-capacity?site=SIM1[&from=RFC3339]. It lists windows
// of any status ending after `from` (default: now), so an operator can see
// drafts as well as the published shortages that annotate orders.
func (s *Server) handleGetPlannedCapacity(w http.ResponseWriter, r *http.Request) {
	site := r.URL.Query().Get("site")
	if site == "" {
		writeProblem(w, http.StatusBadRequest, problemInvalidQueryParameter,
			"query parameter \"site\" is required", r.URL.Path)
		return
	}
	var from *time.Time
	if r.URL.Query().Has("from") {
		// Presence, not non-emptiness: `from=` is an invalid timestamp (400),
		// never a silent "now".
		t, err := time.Parse(timeFormat, r.URL.Query().Get("from"))
		if err != nil {
			writeProblem(w, http.StatusBadRequest, problemInvalidQueryParameter,
				"query parameter \"from\" must be an RFC 3339 timestamp", r.URL.Path)
			return
		}
		from = &t
	}
	windows, err := s.PlannedCapacity.Execute(r.Context(), site, from)
	if err != nil {
		writeError(w, r, err)
		return
	}
	out := make([]plannedCapacityWindowResponse, len(windows))
	for i, c := range windows {
		out[i] = plannedCapacityWindowResponse{
			PlanID: c.PlanID, WarehouseID: c.WarehouseID, Location: c.Location, SiteID: c.SiteID, PathID: c.PathID,
			WindowStart: c.Start.UTC().Format(timeFormat), WindowEnd: c.End.UTC().Format(timeFormat),
			AssignedDemand: c.AssignedDemand, CapacityOverWindow: c.CapacityOverWindow, Shortage: c.Shortage,
			BottleneckStep: c.BottleneckStep, Status: string(c.Status), SupersededBy: c.SupersededBy,
			AsOf: c.AsOf.UTC().Format(timeFormat),
		}
	}
	writeJSON(w, http.StatusOK, plannedCapacityResponse{Site: site, Windows: out})
}

// orderIDParam extracts and validates the {id} path parameter, writing the
// problem response itself when it is not a valid OrderId.
func orderIDParam(w http.ResponseWriter, r *http.Request) (shared.OrderId, bool) {
	id, err := shared.NewOrderId(chi.URLParam(r, "id"))
	if err != nil {
		writeError(w, r, err)
		return "", false
	}
	return id, true
}

// corsMiddleware allows the warehouse-console browser SPA (and this
// service's own future MFE remote dev origin) to call this API directly
// from the browser. REST and MCP are unauthenticated by decision
// (ADR-0012 removed the static-bearer layer), so credentials are never
// needed here. The "Authorization" header stays in AllowedHeaders for
// benign compatibility with callers that still send an empty or ignored
// Authorization header — nothing reads it. CORS_ALLOWED_ORIGINS
// overrides the local-dev default (comma-separated) for staging/prod
// deployments.
//
// "Idempotency-Key" is allowed because the operator MFE sends one on every
// POST (ADR 0038; the service requires it with Postgres, ADR 0023, ADR 0048):
// without it the browser's preflight fails and the POST is never sent.
// "Idempotency-Replayed" and "Location" are exposed so a browser caller can
// read them.
func corsMiddleware() func(http.Handler) http.Handler {
	origins := []string{"http://localhost:5173", "http://localhost:5181"}
	if v := os.Getenv("CORS_ALLOWED_ORIGINS"); v != "" {
		origins = strings.Split(v, ",")
	}
	return cors.Handler(cors.Options{
		AllowedOrigins:   origins,
		AllowedMethods:   []string{http.MethodGet, http.MethodPost, http.MethodPut, http.MethodDelete},
		AllowedHeaders:   []string{"Content-Type", "Authorization", "Idempotency-Key"},
		ExposedHeaders:   []string{"Location", IdempotencyReplayedHeader},
		AllowCredentials: false,
		MaxAge:           300,
	})
}
