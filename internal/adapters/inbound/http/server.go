package http

import (
	"encoding/json"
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

	"github.com/claudioed/labor-performance/internal/application/ports"
	"github.com/claudioed/labor-performance/internal/application/usecases"
	"github.com/claudioed/labor-performance/internal/domain/shared"
	"github.com/claudioed/labor-performance/internal/domain/standard"
)

// healthzPath is the kubelet liveness probe route, excluded from spans and the
// request-duration histogram (probes must not emit telemetry samples).
const healthzPath = "/healthz"

// DefaultServiceName labels this service in logs, spans and metrics when
// the caller does not supply one. It matches the OTel resource's
// service.name.
const DefaultServiceName = "labor-performance"

// DefaultReportsServiceName is the reports reader's equivalent default
// (cmd/labor-reports), matching that binary's OTEL_SERVICE_NAME fallback.
const DefaultReportsServiceName = "labor-performance-reports"

// Server holds every use case the HTTP adapter depends on.
type Server struct {
	DefineStandard         *usecases.DefineStandard
	GetStandard            *usecases.GetStandard
	GetAssociateScorecard  *usecases.GetAssociateScorecard
	GetTaskTypePerformance *usecases.GetTaskTypePerformance
	GetUtilization         *usecases.GetUtilization
	// IdempotencyPool wires RequireIdempotencyKey onto POST /standards (see
	// idempotency.go). The shipped binary always sets it (Postgres is the
	// only runtime, ADR 0034); it is nil only in handler unit tests that
	// build a Server without a database, where the middleware is skipped
	// because it needs a real pgxpool.Pool to begin its own transaction.
	IdempotencyPool *pgxpool.Pool
	// Readiness backs GET /readyz: the drain gate flipped to not-ready as
	// the FIRST step of shutdown plus the Postgres and Kafka checks
	// (NewReadiness), distinct from /healthz (liveness, never flipped). The
	// shipped binary always builds it with NewReadiness; a nil Readiness
	// (handler unit tests) reports ready.
	Readiness *Readiness
}

// NewRouter builds the chi router for every endpoint in CLAUDE.md's REST
// API. A nil logger defaults to slog.Default(); an empty serviceName
// defaults to DefaultServiceName.
//
// Middleware order matters here (fleet-standard-metrics ADR, Tier 1 item
// 2): otelchi runs before RequestLogger so the request context already
// carries a span by the time a line is logged, which is what lets the
// telemetry slog handler stamp trace_id/span_id onto it. WithChiRoutes
// resolves the route pattern up front, so spans/metrics are labeled
// "/standards/{taskType}" rather than one distinct name per task type.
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
	r.Use(middleware.Recoverer)
	r.Use(corsMiddleware())
	// A NUL (U+0000) in the path or a body is a client error here, never a
	// Postgres 22021 -> 500 (ADR 0034); it runs before the route-scoped
	// idempotency middleware so a rejected request never records its key.
	r.Use(rejectNUL)
	// An unknown route or a wrong method is an RFC 7807 problem, not chi's
	// text/plain default.
	r.NotFound(handleRouteNotFound)
	r.MethodNotAllowed(methodNotAllowedFor(r))

	// /healthz stays outside any route group; it never needed a
	// credential and still doesn't now that REST auth is gone.
	r.Get("/healthz", s.handleHealthz)
	// /readyz is distinct from /healthz (ADR-0017 §graceful shutdown):
	// liveness never flips, readiness flips to not-ready as the FIRST
	// step of shutdown so a Kubernetes readinessProbe pointed here
	// stops routing new traffic during the drain window that follows.
	r.Get("/readyz", s.handleReadyz)

	// POST /standards is route-scoped (r.With, not r.Use) behind
	// RequireIdempotencyKey — it is this service's one true
	// resource-creation endpoint (DefineStandard mints a fresh
	// StandardId server-side; a lost 201 response and a client retry
	// would otherwise silently close-and-redefine the standard a
	// second time). The shipped binary always passes the Postgres pool
	// (ADR 0034), so the Idempotency-Key check is always on there; a nil
	// pool exists only so handler unit tests can build a Server without a
	// database. See docs/docs/adr/0016-idempotency-key-middleware.md.
	if s.IdempotencyPool != nil {
		r.With(RequireIdempotencyKey(s.IdempotencyPool)).Post("/standards", s.handleDefineStandard)
	} else {
		r.Post("/standards", s.handleDefineStandard)
	}
	r.Get("/standards/{taskType}", s.handleGetStandard)
	r.Get("/associates/{associateId}/scorecard", s.handleGetAssociateScorecard)
	r.Get("/task-types/{taskType}/performance", s.handleGetTaskTypePerformance)
	r.Get("/task-types/{taskType}/utilization", s.handleGetTaskTypeUtilization)
	r.Get("/associates/{associateId}/utilization", s.handleGetAssociateUtilization)

	return r
}

func (s *Server) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{statusKey: "ok"})
}

func (s *Server) handleDefineStandard(w http.ResponseWriter, r *http.Request) {
	var req defineStandardRequest
	if !decodeJSON(w, r, &req) {
		return
	}

	taskType, err := shared.NewTaskType(req.TaskType)
	if err != nil {
		writeError(w, r, err)
		return
	}

	unit, err := shared.NewHandlingUnit(req.HandlingUnit)
	if err != nil {
		writeError(w, r, err)
		return
	}

	site, err := shared.NewSiteCode(req.SiteCode)
	if err != nil {
		writeError(w, r, err)
		return
	}

	spec := usecases.DefineStandardSpec{
		TaskType: taskType, HandlingUnit: unit, SiteCode: site,
		ExpectedSeconds: req.ExpectedSeconds, TravelComponentSeconds: req.TravelComponentSeconds,
	}
	if req.TeamLift != nil {
		spec.TeamLift = &usecases.TeamLiftSpec{ThresholdG: req.TeamLift.ThresholdG, ExpectedSeconds: req.TeamLift.ExpectedSeconds}
	}
	st, err := s.DefineStandard.ExecuteSpec(r.Context(), spec)
	if err != nil {
		writeError(w, r, err)
		return
	}

	writeJSON(w, http.StatusCreated, standardResponseOf(st))
}

func (s *Server) handleGetStandard(w http.ResponseWriter, r *http.Request) {
	taskType, err := shared.NewTaskType(chi.URLParam(r, "taskType"))
	if err != nil {
		writeError(w, r, err)
		return
	}

	// The optional handlingUnit query asks "which standard applies to this
	// handle": the unit's own standard when declared, else the task-type-
	// only one (most specific wins, ADR 0035). Without it the answer is the
	// task-type-only standard, as before.
	unit, err := shared.NewHandlingUnit(r.URL.Query().Get("handlingUnit"))
	if err != nil {
		writeError(w, r, err)
		return
	}

	// The optional siteCode query reads that site's standard EXACTLY (ADR
	// 0038): no fallback to the site-less one, 404 when the site has none.
	// Without it the answer is the site-less standard, as before.
	site, err := shared.NewSiteCode(r.URL.Query().Get("siteCode"))
	if err != nil {
		writeError(w, r, err)
		return
	}

	st, err := s.GetStandard.ExecuteForSite(r.Context(), taskType, unit, site)
	if err != nil {
		writeError(w, r, err)
		return
	}

	writeJSON(w, http.StatusOK, standardResponseOf(st))
}

func (s *Server) handleGetAssociateScorecard(w http.ResponseWriter, r *http.Request) {
	associateId := shared.AssociateId(chi.URLParam(r, "associateId"))

	sc, err := s.GetAssociateScorecard.Execute(r.Context(), associateId)
	if err != nil {
		writeError(w, r, err)
		return
	}

	writeJSON(w, http.StatusOK, toScorecardResponse(sc))
}

func (s *Server) handleGetTaskTypePerformance(w http.ResponseWriter, r *http.Request) {
	taskType, err := shared.NewTaskType(chi.URLParam(r, "taskType"))
	if err != nil {
		writeError(w, r, err)
		return
	}

	tp, err := s.GetTaskTypePerformance.Execute(r.Context(), taskType)
	if err != nil {
		writeError(w, r, err)
		return
	}

	writeJSON(w, http.StatusOK, taskTypePerformanceResponse{
		TaskType:          string(tp.TaskType),
		TaskCount:         tp.TaskCount,
		MeanEfficiencyPct: tp.MeanEfficiencyPct,
		MeanActualSeconds: tp.MeanActualSeconds,
	})
}

func (s *Server) handleGetTaskTypeUtilization(w http.ResponseWriter, r *http.Request) {
	taskType, err := shared.NewTaskType(chi.URLParam(r, "taskType"))
	if err != nil {
		writeError(w, r, err)
		return
	}

	result, err := s.GetUtilization.ForTaskType(r.Context(), taskType, windowParam(r))
	if err != nil {
		writeError(w, r, err)
		return
	}

	writeJSON(w, http.StatusOK, toUtilizationResponse(result))
}

func (s *Server) handleGetAssociateUtilization(w http.ResponseWriter, r *http.Request) {
	associateId := shared.AssociateId(chi.URLParam(r, "associateId"))

	result, err := s.GetUtilization.ForAssociate(r.Context(), associateId, windowParam(r))
	if err != nil {
		writeError(w, r, err)
		return
	}

	writeJSON(w, http.StatusOK, toUtilizationResponse(result))
}

// windowParam parses the "window" query param as a Go duration string
// (e.g. "1h", "30m"). An absent or malformed value resolves to zero,
// which GetUtilization's callers treat as "apply the default" — a typo
// here must degrade gracefully, not 400, mirroring every other tuning
// knob in this fleet.
func windowParam(r *http.Request) time.Duration {
	raw := r.URL.Query().Get("window")
	if raw == "" {
		return 0
	}
	d, err := time.ParseDuration(raw)
	if err != nil {
		return 0
	}
	return d
}

func toUtilizationResponse(result usecases.UtilizationResult) utilizationResponse {
	return utilizationResponse{
		TaskType:       string(result.TaskType),
		AssociateId:    string(result.AssociateId),
		Associates:     result.Associates,
		WindowSeconds:  result.WindowSeconds,
		TaskSeconds:    result.TaskSeconds,
		IdleSeconds:    result.IdleSeconds,
		OpenGapSeconds: result.OpenGapSeconds,
		UtilizationPct: result.UtilizationPct,
	}
}

const timeFormat = time.RFC3339

func toStandardResponse(taskType shared.TaskType, expectedSeconds int64, travelComponentSeconds *int64, effectiveFrom time.Time, effectiveTo *time.Time) standardResponse {
	var to *string
	if effectiveTo != nil {
		formatted := effectiveTo.UTC().Format(timeFormat)
		to = &formatted
	}
	return standardResponse{
		TaskType:               string(taskType),
		ExpectedSeconds:        expectedSeconds,
		TravelComponentSeconds: travelComponentSeconds,
		EffectiveFrom:          effectiveFrom.UTC().Format(timeFormat),
		EffectiveTo:            to,
	}
}

// standardResponseOf maps a LaborStandard to its response body, adding the
// ADR 0035 handling-unit fields and the ADR 0038 site code only when the
// standard has them.
func standardResponseOf(st *standard.LaborStandard) standardResponse {
	resp := toStandardResponse(st.TaskType(), st.ExpectedSeconds(), st.TravelComponentSeconds(), st.EffectiveFrom(), st.EffectiveTo())
	resp.HandlingUnit = string(st.HandlingUnit())
	resp.SiteCode = string(st.SiteCode())
	if tl := st.TeamLift(); tl != nil {
		resp.TeamLift = &teamLiftResponse{ThresholdG: tl.ThresholdG(), ExpectedSeconds: tl.ExpectedSeconds(), Operators: tl.Operators()}
	}
	return resp
}

func toScorecardResponse(sc ports.Scorecard) scorecardResponse {
	byType := make(map[string]taskTypeBreakdownResponse, len(sc.ByTaskType))
	for tt, b := range sc.ByTaskType {
		byType[string(tt)] = taskTypeBreakdownResponse{
			TaskCount:         b.TaskCount,
			MeanEfficiencyPct: b.MeanEfficiencyPct,
		}
	}
	return scorecardResponse{
		AssociateId:       string(sc.AssociateId),
		TaskCount:         sc.TaskCount,
		MeanEfficiencyPct: sc.MeanEfficiencyPct,
		ByTaskType:        byType,
		Trend:             string(sc.Trend),
		CoachingFlag:      sc.CoachingFlag,
	}
}

func decodeJSON(w http.ResponseWriter, r *http.Request, dest any) bool {
	if err := json.NewDecoder(r.Body).Decode(dest); err != nil {
		writeProblem(w, http.StatusBadRequest, problemMalformedJSON, err.Error(), r.URL.Path)
		return false
	}
	return true
}

// writeError writes a domain/application error as an RFC 7807
// (application/problem+json) response.
func writeError(w http.ResponseWriter, r *http.Request, err error) {
	writeProblem(w, statusFor(err), problemFor(err), err.Error(), r.URL.Path)
}

// writeProblem is the one writer of a problem answer. It marks the idempotency middleware's
// capturing writer with the problem type's replay class (replay_class.go) before the status is
// written: the middleware reads that mark, never the slug.
func writeProblem(w http.ResponseWriter, status int, info problemInfo, detail, instance string) {
	markReplayClass(w, info.class)
	w.Header().Set("Content-Type", "application/problem+json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(problemDetails{
		Type:     problemBaseURI + info.slug,
		Title:    info.title,
		Status:   status,
		Detail:   detail,
		Instance: instance,
	})
}

// statusKey is the JSON key of the minimal {"status": "..."} body the
// health and readiness endpoints answer with.
const statusKey = "status"

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

// corsMiddleware allows the warehouse-console browser SPA (and this
// service's own future labor-mfe remote dev origin) to call this API
// directly from the browser. CORS_ALLOWED_ORIGINS overrides the local-dev
// default (comma-separated) for staging/prod deployments. No labor-mfe
// screen exists yet in this round — see the README's "Deferred (v1)"
// section — but CORS ships now, matching the fleet's convention that CORS
// is added alongside a service's first console-facing REST surface.
func corsMiddleware() func(http.Handler) http.Handler {
	return cors.Handler(cors.Options{
		AllowedOrigins: allowedOrigins(),
		AllowedMethods: []string{http.MethodGet, http.MethodPost},
		// Idempotency-Key is listed alongside Authorization (kept from the
		// pre-ADR-0012 auth layer; the architecture fitness test tolerates
		// it) because POST /standards's idempotency middleware (ADR-0016)
		// requires the header: a browser (the labor-mfe remote) sending it
		// on a preflighted POST would be rejected by the browser itself
		// without an explicit allow entry.
		AllowedHeaders:   []string{"Content-Type", "Authorization", "Idempotency-Key"},
		AllowCredentials: false,
		MaxAge:           300,
	})
}

// readOnlyCORSMiddleware is corsMiddleware for the reports reader
// (cmd/labor-reports): same origin policy, but GET only. The reports
// server has no write surface, so advertising POST in
// Access-Control-Allow-Methods would be a claim that is simply untrue.
func readOnlyCORSMiddleware() func(http.Handler) http.Handler {
	return cors.Handler(cors.Options{
		AllowedOrigins:   allowedOrigins(),
		AllowedMethods:   []string{http.MethodGet},
		AllowedHeaders:   []string{"Content-Type", "Authorization"},
		AllowCredentials: false,
		MaxAge:           300,
	})
}

// allowedOrigins resolves the browser origins permitted to call this
// service, from CORS_ALLOWED_ORIGINS (comma-separated) or the local-dev
// default. Shared by the OLTP and reports routers so the two servers can
// never drift onto different origin policies.
func allowedOrigins() []string {
	if v := os.Getenv("CORS_ALLOWED_ORIGINS"); v != "" {
		return strings.Split(v, ",")
	}
	return []string{"http://localhost:5173", "http://localhost:5187"}
}
