// Command order-projector is the WRITER composition root of the
// order-management "Order Funnel & Allocation Health" data product. It
// consumes the analytics Kafka topic, projects each event into the analytical
// Postgres database via the idempotent PostgresProjection, and serves only a
// health endpoint on an admin port. It is the single writer of the analytical
// database and serves no reports; the reader (cmd/order-reports) is a separate
// deployable (ADR-0006).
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

	inboundkafka "github.com/claudioed/order-management/internal/adapters/inbound/kafka"
	"github.com/claudioed/order-management/internal/adapters/outbound/analyticsstore"
	outboundkafka "github.com/claudioed/order-management/internal/adapters/outbound/kafka"
	"github.com/claudioed/order-management/internal/adapters/outbound/postgres"
	"github.com/claudioed/order-management/internal/adapters/outbound/telemetry"
	"github.com/claudioed/order-management/internal/application/errdesc"
	"github.com/claudioed/order-management/internal/bootretry"
	"github.com/claudioed/order-management/internal/consumerdeath"
)

// telemetryFlushTimeout bounds the final export attempt on shutdown,
// matching cmd/order.
const telemetryFlushTimeout = 5 * time.Second

// errMissingAnalyticsURL is returned when ANALYTICS_DATABASE_URL is unset: the
// projector is the writer of the analytical database and cannot start without
// it.
var errMissingAnalyticsURL = errors.New("ANALYTICS_DATABASE_URL is required")

// errProjectorNeedsBrokers is the ADR 0056 boot error for the analytics
// consumer with no broker list: there is deliberately no localhost default
// to fall back on (ADR 0055's rule for cmd/order's publisher, extended to
// this binary).
var errProjectorNeedsBrokers = errors.New("order-projector requires KAFKA_BROKERS: there is no default broker list (the analytics topic is its only input; ADR 0056)")

func main() {
	if err := run(); err != nil {
		slog.Error("order-projector exited with error", "error", err)
		os.Exit(1)
	}
}

// setupTelemetry wires OTel (ADR-0009): the projector serves an admin HTTP
// endpoint and runs the Kafka consumer + analytical-DB writes, so it gets
// the same non-blocking setup as cmd/order (an unreachable Collector
// degrades to dropped telemetry, never a process that won't start). The
// returned func flushes on shutdown, bounded by telemetryFlushTimeout.
func setupTelemetry(logger *slog.Logger) (func(), error) {
	shutdown, err := telemetry.Setup(
		context.Background(),
		getenv("OTEL_SERVICE_NAME", "order-projector"),
		getenv("SERVICE_VERSION", telemetry.DefaultServiceVersion),
		getenv("OTEL_EXPORTER_OTLP_ENDPOINT", telemetry.DefaultEndpoint),
	)
	if err != nil {
		return nil, err
	}
	return func() {
		flushCtx, cancel := context.WithTimeout(context.Background(), telemetryFlushTimeout)
		defer cancel()
		if err := shutdown(flushCtx); err != nil {
			logger.Warn("telemetry flush failed on shutdown", "error", err)
		}
	}, nil
}

func run() error {
	logger := newLogger(getenv("LOG_LEVEL", "info"))
	slog.SetDefault(logger)

	// ADR 0056: validate the runtime configuration BEFORE telemetry, the
	// admin listener or any dial; every problem is an error naming its
	// variable (as cmd/order's validateBootEnv does, ADR 0055).
	if err := validateBootEnv(); err != nil {
		return err
	}

	flushTelemetry, err := setupTelemetry(logger)
	if err != nil {
		return err
	}
	defer flushTelemetry()

	rootCtx := context.Background()

	adminAddr := getenv("ADMIN_ADDR", ":8091")
	analyticsURL := os.Getenv("ANALYTICS_DATABASE_URL")
	kafkaBrokers := splitBrokers(os.Getenv("KAFKA_BROKERS"))
	migrationsPath := getenv("ANALYTICS_MIGRATIONS_PATH", "migrations/analytics")

	// The projector owns the analytical schema: run its migrations on
	// start. Retried with exponential backoff, mirroring cmd/order's
	// buildRepoAdapters: in this cluster every injected pod's first
	// outbound TCP dial (Postgres included) is reset ~10s after the app
	// starts (Istio native sidecars; holdApplicationUntilProxyStarts is a
	// no-op for them), and a single attempt turns that transient
	// condition into CrashLoopBackOff. This does not weaken fail-closed:
	// after the budget (5 attempts, 15s of backoff) is exhausted this
	// still returns the real
	// underlying error and the caller still refuses to boot.
	if err := bootretry.Retry(rootCtx, logger, "run analytics migrations", func() error {
		return postgres.RunMigrations(analyticsURL, migrationsPath)
	}); err != nil {
		return err
	}

	pool, err := analyticsstore.NewPool(rootCtx, analyticsURL)
	if err != nil {
		return err
	}
	defer pool.Close()

	// NewPool/ParseConfig do not themselves establish a connection, so
	// without this the first real failure would surface inside the first
	// consumed message rather than at boot.
	if err := bootretry.Retry(rootCtx, logger, "ping analytics database", func() error {
		return pool.Ping(rootCtx)
	}); err != nil {
		return err
	}

	projection := analyticsstore.NewPostgresProjection(pool)
	consumed := analyticsstore.NewConsumedEventsRepo(pool)
	consumer := inboundkafka.NewAnalyticsConsumer(kafkaBrokers, outboundkafka.AnalyticsTopic, projection, consumed, logger)
	defer func() { _ = consumer.Close() }()

	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})
	srv := &http.Server{Addr: adminAddr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}

	go func() {
		logger.Info("projector admin server listening", "addr", adminAddr)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Error("projector admin server failed", "error", err)
		}
	}()

	consumerCtx, cancelConsumer := context.WithCancel(context.Background())
	deaths := consumerdeath.New()
	go func() {
		logger.Info("analytics consumer starting", "topic", outboundkafka.AnalyticsTopic, "group", inboundkafka.AnalyticsConsumerGroup, "brokers", kafkaBrokers)
		deaths.Watch(consumerCtx, "analytics consumer", logger, consumer.Run)
	}()

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	if err := waitForStop(stop, deaths); err != nil {
		cancelConsumer()
		return err
	}

	cancelConsumer()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return srv.Shutdown(ctx)
}

// validateBootEnv enforces the ADR 0056 runtime: the projector is the
// writer of the analytical database (ANALYTICS_DATABASE_URL mandatory) and
// dials only configured brokers (KAFKA_BROKERS mandatory, no localhost
// default). It runs BEFORE telemetry, the admin listener or any dial, and
// every problem is an error naming its variable, so a misconfigured
// deployment fails fast at boot instead of coming up "healthy" on a broker
// list nobody configured.
func validateBootEnv() error {
	if strings.TrimSpace(os.Getenv("ANALYTICS_DATABASE_URL")) == "" {
		return errMissingAnalyticsURL
	}
	if len(splitBrokers(os.Getenv("KAFKA_BROKERS"))) == 0 {
		return errProjectorNeedsBrokers
	}
	return nil
}

// splitBrokers parses the comma-separated KAFKA_BROKERS list, trimming
// whitespace and dropping empty entries (so a blank or comma-only value is
// "unset", the same reading cmd/order gives it).
func splitBrokers(raw string) []string {
	var out []string
	for _, b := range strings.Split(raw, ",") {
		if b = strings.TrimSpace(b); b != "" {
			out = append(out, b)
		}
	}
	return out
}

// waitForStop blocks until a termination signal arrives (nil: shut down
// gracefully) or the analytics consumer dies on its own (its error: the
// process must exit non-zero so the pod restarts, ADR 0045). A death that
// lands together with a signal is part of the shutdown, not a crash.
func waitForStop(stop <-chan os.Signal, deaths *consumerdeath.Deaths) error {
	select {
	case <-stop:
		return nil
	case err := <-deaths.C():
		if len(stop) > 0 {
			return nil
		}
		return err
	}
}

// newLogger builds the process-wide structured logger. LOG_LEVEL maps
// debug|info|warn|error (case-insensitive) to the matching slog.Level,
// defaulting to Info for unset or unrecognized values.
func newLogger(level string) *slog.Logger {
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
	return slog.New(telemetry.WithTraceContext(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: lvl, ReplaceAttr: errdesc.ReplaceAttr})))
}

func getenv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
