// Command order is the composition root: it wires env config into
// adapters, adapters into use cases, and use cases into the HTTP router.
// It is the only package that reads environment variables and the only
// package that knows both a port and its implementation. The root is split
// by concern within package main:
//
//	main.go          run(): the startup sequence, in order
//	config.go        env readers (getenv, durations, DB/migration settings)
//	adapters.go      repo + event-publisher selection (memory vs Postgres)
//	kafka.go         Kafka publishing, outbox relay, RepromiseOrder consumer
//	outbound.go      inventory-storage client, catalogue, promise policy
//	product_classification.go  ADR 0036 local classification copy + consumer
//	http.go          inbound server + http.Server construction
//	housekeeping.go  idempotency/outbox sweeper
//	shutdown.go      serve loop and ADR-0025 graceful shutdown
//	release_confirmation.go  ADR 0043 release-confirmation loop (config, consumer, timeout sweep)
//	planned_capacity.go, wiring.go  ADR 0031 / catalogue consumers
package main

import (
	"context"
	"log/slog"
	"os"
	"strings"
	"time"

	inboundhttp "github.com/claudioed/order-management/internal/adapters/inbound/http"
	"github.com/claudioed/order-management/internal/adapters/outbound/system"
	"github.com/claudioed/order-management/internal/adapters/outbound/telemetry"
	"github.com/claudioed/order-management/internal/consumerdeath"
)

// DefaultSiteId is used when DEFAULT_SITE_ID is unset. DEFAULT_SITE_ID is
// the site an order is promised against when it carries no caller-assigned
// fulfillmentSiteId (ADR 0044); an order that carries one is promised
// against its own site (ADR 0047, see order.PromiseSiteFor).
const DefaultSiteId = "site-1"

func main() {
	if err := run(); err != nil {
		slog.Error("service exited with error", "error", err)
		os.Exit(1)
	}
}

func run() error {
	logger := newLogger(getenv("LOG_LEVEL", "info"))
	slog.SetDefault(logger)

	ctx := context.Background()

	// ADR 0055: validate the runtime configuration BEFORE telemetry, the
	// listener or any dial; every problem is an error naming its variable.
	db, eventPublisher, err := validateBootEnv()
	if err != nil {
		return err
	}

	// ADR 0045: every Kafka consumer goroutine reports an unexpected stop
	// here; serveAndShutdown ends the process on the first.
	deaths := consumerdeath.New()

	serviceName, shutdownTelemetry, err := setupServiceTelemetry(ctx, logger)
	if err != nil {
		return err
	}
	defer flushTelemetry(shutdownTelemetry, logger)

	orderMetrics, err := telemetry.NewOrderMetrics()
	if err != nil {
		return err
	}

	// ADR 0036/0043/0051: validate every feature's configuration before
	// anything else is built, so a bad mode fails boot first.
	classificationCfg, releaseConfirmationCfg, outboundShippingCfg, err := validateFeatureConfigs(logger)
	if err != nil {
		return err
	}
	allocationDetail, err := parseAllocationDetailMode(os.Getenv(allocationDetailModeEnv))
	if err != nil {
		return err
	}

	orders, publisher, dbPool, uow, relay, closeAdapters, err := buildRepoAdapters(ctx, db.url, db.migrationsURL, db.migrationsPath, eventPublisher, logger)
	if err != nil {
		return err
	}
	defer closeAdapters()

	repromiseProcessed := buildRepromiseProcessedEvents(dbPool)

	// readiness gates GET /readyz (ADR-0025); see drainUnderShutdown.
	readiness := &inboundhttp.Readiness{}

	inventory := wireInventoryClient(logger)
	classification := buildProductClassification(classificationCfg, dbPool, logger)

	catalogue, cptSchedule, capacity, closeCatalogue, err := wireCatalogue(ctx, logger, deaths)
	if err != nil {
		return err
	}
	defer closeCatalogue()

	promise := buildPromisePolicy(catalogue, cptSchedule, capacity, logger)

	clock := system.Clock{}
	server := buildInboundServer(orders, publisher, clock, promise, inventory, classification.lookup, catalogue, orderMetrics, uow, buildReleaseConfirmations(releaseConfirmationCfg, dbPool), allocationDetail, dbPool, readiness, logger)

	// ADR 0036: in kafka mode the local classification copy's consumer
	// runs for the process lifetime; its stop runs after the HTTP drain
	// (serveAndShutdown returns first) and before the pool closes.
	defer classification.startConsumer(logger, deaths)()

	// ADR 0043: with RELEASE_CONFIRMATION_MODE=kafka the consumer of
	// wes-work-planning's WorkUnitCreated runs for the process lifetime; off
	// (the default) starts nothing.
	defer startReleaseConfirmationConsumer(releaseConfirmationCfg, dbPool, clock, logger, deaths)()

	// ADR 0051: with OUTBOUND_SHIPPING_CONSUMER_MODE=kafka the consumer
	// of outbound-shipping's ShipmentConfirmed/PackageMissedLoad runs for
	// the process lifetime; off (the default) starts nothing.
	defer startOutboundShippingConsumer(outboundShippingCfg, dbPool, orders, publisher, uow, clock, promise, repromiseProcessed, buildDemandProjection(logger), logger, deaths)()

	// ADR 0031 planned capacity: a nil value (consumer-group env unset)
	// leaves everything below exactly as before.
	if pc := buildPlannedCapacity(dbPool, logger); pc != nil {
		pc.attach(server, clock)
		defer pc.startConsumer(logger, deaths)()
	}

	repromiseConsumerCtx, cancelRepromiseConsumer := context.WithCancel(context.Background())
	defer cancelRepromiseConsumer()
	repromiseOrder := newRepromiseOrder(orders, publisher, clock, promise, repromiseProcessed, uow, logger, buildDemandProjection(logger))
	repromiseConsumer := newRepromiseConsumer(repromiseOrder, logger)

	httpServer := buildHTTPServer(server, serviceName, logger)

	return serveAndShutdown(logger, getenv("HTTP_ADDR", ":8080"), httpServer, repromiseConsumer, repromiseConsumerCtx, cancelRepromiseConsumer, readiness, relay, deaths)
}

// validateFeatureConfigs validates the PRODUCT_CLASSIFICATION_*
// (ADR 0036), RELEASE_CONFIRMATION_* (ADR 0043) and OUTBOUND_SHIPPING_*
// (ADR 0051) settings before any adapter is built, so a bad mode fails
// boot first.
func validateFeatureConfigs(logger *slog.Logger) (classificationConfig, releaseConfirmationConfig, outboundShippingConfig, error) {
	classificationCfg, err := classificationConfigFromEnv()
	if err != nil {
		return classificationConfig{}, releaseConfirmationConfig{}, outboundShippingConfig{}, err
	}
	releaseConfirmationCfg, err := releaseConfirmationConfigFromEnv(logger)
	if err != nil {
		return classificationConfig{}, releaseConfirmationConfig{}, outboundShippingConfig{}, err
	}
	outboundShippingCfg, err := outboundShippingConfigFromEnv()
	if err != nil {
		return classificationConfig{}, releaseConfirmationConfig{}, outboundShippingConfig{}, err
	}
	return classificationCfg, releaseConfirmationCfg, outboundShippingCfg, nil
}

// validateBootEnv enforces the ADR 0055 runtime: Postgres is the only
// persistence (DATABASE_URL mandatory, no in-memory mode) and a Kafka
// publisher needs a real broker list (no localhost default). It runs
// BEFORE telemetry, the listener or any dial, and every problem is an
// error naming its variable, so a misconfigured deployment fails fast at
// boot instead of coming up "healthy" on test doubles.
func validateBootEnv() (dbConfig, string, error) {
	db := dbConfigFromEnv()
	if strings.TrimSpace(db.url) == "" {
		return dbConfig{}, "", errNoDatabaseURL
	}
	eventPublisher := getenv("EVENT_PUBLISHER", "log")
	if strings.EqualFold(strings.TrimSpace(eventPublisher), "kafka") && len(splitBrokers(os.Getenv("KAFKA_BROKERS"))) == 0 {
		return dbConfig{}, "", errKafkaPublisherNeedsBrokers
	}
	return db, eventPublisher, nil
}

// setupServiceTelemetry wires OTel before any adapter is built, so every
// subsequent adapter is built against the real providers rather than the
// no-op globals. Export is non-blocking: an unreachable Collector costs
// telemetry, never availability. It returns the resolved service name
// (the HTTP router's metrics label needs it) alongside the shutdown
// flush, which the caller defers.
func setupServiceTelemetry(ctx context.Context, logger *slog.Logger) (string, func(context.Context) error, error) {
	serviceName := getenv("OTEL_SERVICE_NAME", inboundhttp.DefaultServiceName)
	otlpEndpoint := getenv("OTEL_EXPORTER_OTLP_ENDPOINT", telemetry.DefaultEndpoint)
	shutdownTelemetry, err := telemetry.Setup(ctx, serviceName, getenv("SERVICE_VERSION", telemetry.DefaultServiceVersion), otlpEndpoint)
	if err != nil {
		return "", nil, err
	}
	logger.Info("telemetry configured",
		"service_name", serviceName,
		"service_version", getenv("SERVICE_VERSION", telemetry.DefaultServiceVersion),
		"environment", getenv("ENVIRONMENT", telemetry.DefaultEnvironment),
		"otlp_endpoint", otlpEndpoint,
	)
	return serviceName, shutdownTelemetry, nil
}

// flushTelemetry runs the OTel shutdown flush under a bounded context; a
// failed flush is logged, never fatal.
func flushTelemetry(shutdownTelemetry func(context.Context) error, logger *slog.Logger) {
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := shutdownTelemetry(shutdownCtx); err != nil {
		logger.Warn("telemetry shutdown did not flush cleanly", "error", err)
	}
}
