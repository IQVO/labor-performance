// Command mcp is the composition root for the Labor Performance MCP
// server: it wires env config to outbound adapters, adapters to the read
// use cases, and those to the inbound MCP adapter, then serves MCP over
// Streamable HTTP. It is a second, independent deployable alongside
// cmd/labor (the HTTP + Kafka-consumer service), per ADR-0009.
//
// labor-performance exposes no write use case over MCP: DefineStandard is
// driven by an operator over chi HTTP and RecordTaskPerformance is driven
// by fulfillment-execution's TaskCompleted event over Kafka -- neither is
// a decision an MCP-calling agent should make on this context's behalf.
// This server therefore wires only the four read use cases
// (GetAssociateScorecard, GetTaskTypePerformance, GetStandard,
// GetUtilization) and exposes only read tools.
package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/riandyrn/otelchi"
	otelchimetric "github.com/riandyrn/otelchi/metric"

	inboundmcp "github.com/claudioed/labor-performance/internal/adapters/inbound/mcp"
	"github.com/claudioed/labor-performance/internal/adapters/outbound/bootretry"
	"github.com/claudioed/labor-performance/internal/adapters/outbound/postgres"
	"github.com/claudioed/labor-performance/internal/adapters/outbound/system"
	"github.com/claudioed/labor-performance/internal/adapters/outbound/telemetry"
	"github.com/claudioed/labor-performance/internal/application/ports"
	"github.com/claudioed/labor-performance/internal/application/usecases"
)

func main() {
	if err := run(); err != nil {
		slog.Error("mcp server exited with error", "error", err)
		os.Exit(1)
	}
}

func run() error {
	serviceName := getenv("OTEL_SERVICE_NAME", "labor-performance-mcp")

	logger := slog.New(telemetry.NewTraceHandler(
		newJSONHandler(getenv("LOG_LEVEL", "info")),
	))
	slog.SetDefault(logger)

	// Fail fast, before telemetry, any connection and the listener: a
	// missing DATABASE_URL is a boot error that names it.
	databaseURL := os.Getenv("DATABASE_URL")
	if databaseURL == "" {
		return errNoDatabase
	}

	// Same non-blocking telemetry setup as the HTTP service: an unreachable
	// Collector degrades to dropped telemetry, never a server that won't start.
	shutdownTelemetry, err := telemetry.Setup(
		context.Background(),
		serviceName,
		getenv("SERVICE_VERSION", "dev"),
		getenv("OTEL_EXPORTER_OTLP_ENDPOINT", telemetry.DefaultOTLPEndpoint),
	)
	if err != nil {
		return err
	}
	defer func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := shutdownTelemetry(shutdownCtx); err != nil {
			logger.Warn("telemetry shutdown reported an error", "error", err)
		}
	}()

	httpAddr := getenv("MCP_ADDR", ":8090")
	// See cmd/labor/main.go's identical fallback and buildAdapters' doc
	// comment for the full "why" (session-scoped pg_advisory_lock vs
	// PgBouncer transaction-pooling incompatibility, ADR
	// 0020-migrations-direct-postgres-connection.md, porting
	// order-management's ADR-0029). This binary also runs migrations on
	// start (buildAdapters below), so it needs the same direct-connection
	// split.
	migrationsDatabaseURL := getenv("MIGRATIONS_DATABASE_URL", databaseURL)
	migrationsPath := getenv("MIGRATIONS_PATH", "migrations")

	adapters, closeAdapters, err := buildAdapters(context.Background(), databaseURL, migrationsDatabaseURL, migrationsPath, logger)
	if err != nil {
		return err
	}
	defer closeAdapters()

	// The MCP adapter reuses the SAME read use cases the HTTP adapter uses:
	// GetAssociateScorecard, GetTaskTypePerformance and GetStandard, each
	// over the same repos. No write use case is wired -- see this file's
	// own package doc comment.
	deps := inboundmcp.Deps{
		GetAssociateScorecard:  &usecases.GetAssociateScorecard{Performances: adapters.performances},
		GetTaskTypePerformance: &usecases.GetTaskTypePerformance{Performances: adapters.performances},
		GetStandard:            &usecases.GetStandard{Standards: adapters.standards},
		GetUtilization:         &usecases.GetUtilization{Performances: adapters.performances, IdlePeriods: adapters.idlePeriods, Clock: system.Clock{}},
	}
	server := inboundmcp.NewServer(deps)
	handler := newRouter(inboundmcp.Handler(server), serviceName)

	srv := &http.Server{Addr: httpAddr, Handler: handler, ReadHeaderTimeout: 5 * time.Second}

	go func() {
		logger.Info("mcp server listening (Streamable HTTP)", "addr", httpAddr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("mcp server failed", "error", err)
		}
	}()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	<-ctx.Done()

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return srv.Shutdown(shutdownCtx)
}

// newRouter wraps the MCP handler in a small chi router so the binary
// carries the same HTTP RED instrumentation as every other surface of
// this service (ADR-0008 Tier 1 item 2): otelchi.Middleware starts the
// request span (named after the route pattern via WithChiRoutes, so the
// MCP endpoint is one route name rather than one per session id) and
// otelchimetric records http.server.request.duration, in that order.
//
// GET /healthz answers 200 {"status":"ok"}: MCP is unauthenticated by
// decision (ADR-0012), so probes need no credentials, and the chart's
// tcpSocket probes keep working unchanged. The MCP Streamable HTTP
// endpoint stays mounted at "/" exactly as before.
func newRouter(mcpHandler http.Handler, serviceName string) http.Handler {
	r := chi.NewRouter()
	// Probe endpoints (/healthz) fire every few seconds per pod; excluding them
	// from otelchi spans and the otelchimetric RED histogram keeps dashboards and
	// traces free of health-check noise.
	r.Use(otelchi.Middleware(
		serviceName,
		otelchi.WithChiRoutes(r),
		otelchi.WithRequestMethodInSpanName(true),
		otelchi.WithFilter(func(r *http.Request) bool { return r.URL.Path != "/healthz" }),
	))
	requestDuration := otelchimetric.NewServerRequestDuration(otelchimetric.NewBaseConfig(serviceName))
	r.Use(func(next http.Handler) http.Handler {
		instrumented := requestDuration(next)
		return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			if req.URL.Path == "/healthz" {
				next.ServeHTTP(w, req)
				return
			}
			instrumented.ServeHTTP(w, req)
		})
	})
	r.Get("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})
	r.Handle("/", mcpHandler)
	// /mcp is the fleet's Kong host contract: every chart exposes its MCP
	// server at /api/mcp/<context>, rewritten to exactly /mcp (the other
	// twelve cmd/mcp binaries mount both; found live by exposure-policy
	// section 12 after the chart-owned rollout — this server 404'd on /mcp).
	r.Handle("/mcp", mcpHandler)
	return r
}

// adapterSet is the read-side outbound repos the MCP server needs: the
// Postgres repos, over the same database as cmd/labor so both binaries read
// the same store.
type adapterSet struct {
	standards    ports.StandardRepo
	performances ports.PerformanceRepo
	idlePeriods  ports.IdlePeriodRepo
}

// errNoDatabase is the boot error of a missing DATABASE_URL: the MCP server
// reads the same Postgres as cmd/labor and has no in-memory fallback
// (ADR 0034).
var errNoDatabase = errors.New("DATABASE_URL is required: this context runs on real Postgres")

// buildAdapters wires the Postgres repos over DATABASE_URL, as
// cmd/labor/main.go's buildPersistence does (minus the ProcessedEvents repo,
// which only the Kafka-consuming OLTP binary needs). An empty databaseURL is
// a boot error naming the variable; there is no in-memory fallback.
//
// migrationsDatabaseURL is used ONLY for the golang-migrate step below,
// mirroring cmd/labor/main.go's buildPersistence exactly — see its doc
// comment for the full "why" a direct, non-pooled connection is needed
// here even though the pgxpool opened just after (databaseURL) stays on
// PgBouncer.
func buildAdapters(ctx context.Context, databaseURL, migrationsDatabaseURL, migrationsPath string, logger *slog.Logger) (adapterSet, func(), error) {
	noop := func() {}

	if databaseURL == "" {
		return adapterSet{}, noop, errNoDatabase
	}

	if err := bootretry.Retry(ctx, logger, "run migrations", func() error {
		return postgres.RunMigrations(migrationsDatabaseURL, migrationsPath)
	}); err != nil {
		return adapterSet{}, noop, err
	}

	pool, err := postgres.NewPool(ctx, databaseURL)
	if err != nil {
		return adapterSet{}, noop, err
	}
	// ParseConfig/NewWithConfig do not themselves establish a
	// connection, so without this the first-dial reset would surface
	// inside the first served request instead of at boot.
	if err := bootretry.Retry(ctx, logger, "ping database", func() error {
		return pool.Ping(ctx)
	}); err != nil {
		pool.Close()
		return adapterSet{}, noop, err
	}

	return adapterSet{
		standards:    postgres.NewStandardRepo(pool),
		performances: postgres.NewPerformanceRepo(pool),
		idlePeriods:  postgres.NewIdlePeriodRepo(pool),
	}, pool.Close, nil
}

// newJSONHandler mirrors cmd/labor/main.go's newLogger level parsing
// (case-insensitive, "warning" is an alias of "warn"), kept local to this
// binary so both composition roots stay free-standing.
func newJSONHandler(level string) slog.Handler {
	var lvl slog.Level
	switch strings.ToLower(level) {
	case "debug":
		lvl = slog.LevelDebug
	case "warn", "warning":
		lvl = slog.LevelWarn
	case "error":
		lvl = slog.LevelError
	default:
		lvl = slog.LevelInfo
	}
	return slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: lvl})
}

func getenv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
