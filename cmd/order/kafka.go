package main

import (
	"errors"
	"log/slog"
	"os"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	inboundkafka "github.com/claudioed/order-management/internal/adapters/inbound/kafka"
	kafkaadapter "github.com/claudioed/order-management/internal/adapters/outbound/kafka"
	"github.com/claudioed/order-management/internal/adapters/outbound/postgres"
	"github.com/claudioed/order-management/internal/application/ports"
	"github.com/claudioed/order-management/internal/application/usecases"
	"github.com/claudioed/order-management/internal/domain/order"
)

// errKafkaPublisherNeedsBrokers is the ADR 0055 boot error for a Kafka
// publisher with no broker list: there is deliberately no localhost default
// to fall back on.
var errKafkaPublisherNeedsBrokers = errors.New("EVENT_PUBLISHER=kafka requires KAFKA_BROKERS: there is no default broker list (no in-memory or log runtime for published events; ADR 0055)")

// newRepromiseOrder builds the use case behind the RepromiseOrder
// consumer (ADR 0014 §5 / ADR 0018).
func newRepromiseOrder(orders ports.OrderRepo, publisher ports.EventPublisher, clock ports.Clock, promise order.PromisePolicy, repromiseProcessed ports.RepromiseProcessedEvents, uow ports.UnitOfWork, logger *slog.Logger, demand usecases.DemandProjectionPolicy) *usecases.RepromiseOrder {
	return &usecases.RepromiseOrder{
		Orders: orders, Promise: promise, Events: publisher, Clock: clock,
		Processed: repromiseProcessed, Logger: logger, DemandProjection: demand, UnitOfWork: uow,
	}
}

// newRepromiseConsumer builds the RepromiseOrder consumer when
// KAFKA_BROKERS is configured, or nil (with a warning) when it is not.
// It is wired independently of PATH_CATALOGUE_SOURCE/EVENT_PUBLISHER:
// it needs its own inbound Kafka consumer on fulfillment-execution's
// warehouse.fulfillment.events topic, gated on KAFKA_BROKERS alone,
// mirroring this repo's other KAFKA_BROKERS-gated conditional
// constructions. A STABLE, shared consumer group
// (kafka.RepromiseConsumerGroup) is used — this is a normal
// at-least-once "process and commit" consumer, not a full-replay
// local-cache one, so it must NOT use a per-process-unique group (see
// that package's doc comment).
func newRepromiseConsumer(repromiseOrder *usecases.RepromiseOrder, logger *slog.Logger) *inboundkafka.RepromiseConsumer {
	kafkaBrokers := os.Getenv("KAFKA_BROKERS")
	if kafkaBrokers == "" {
		logger.Warn("KAFKA_BROKERS not configured; RepromiseOrder consumer will not run, OrderRepromised will never fire",
			"hint", "set KAFKA_BROKERS for a real deployment")
		return nil
	}
	consumer := inboundkafka.NewRepromiseConsumer(strings.Split(kafkaBrokers, ","), repromiseOrder, logger)
	logger.Info("repromise consumer configured",
		"topic", inboundkafka.FulfillmentEventsTopic, "group_id", inboundkafka.RepromiseConsumerGroup)
	return consumer
}

// buildKafkaPublishing wires the EVENT_PUBLISHER=kafka outbound side, on
// top of the Postgres adapters buildRepoAdapters already selected. Every
// event is enqueued once per (event x encoder) — one row for the
// integration topic, one for the analytics topic — in the SAME
// transaction as the aggregate write (via ports.UnitOfWork), so the store
// and both topics can never diverge from what actually happened; a
// background relay (started in run()) drains the rows onto Kafka
// afterwards.
//
// KAFKA_BROKERS must be set (ADR 0055): a broker-less boot that "publishes"
// to a default localhost address is exactly the silent-lost-event failure
// this repo refuses. buildRepoAdapters has already validated it; the check
// here guards direct callers of this function too.
func buildKafkaPublishing(orders ports.OrderRepo, pool *pgxpool.Pool, closeRepos func(), logger *slog.Logger) (ports.EventPublisher, ports.UnitOfWork, *postgres.OutboxRelay, func(), error) {
	brokers := splitBrokers(os.Getenv("KAFKA_BROKERS"))
	if len(brokers) == 0 {
		return nil, nil, nil, nil, errKafkaPublisherNeedsBrokers
	}

	// Integration encoder/writer: forwards OrderAllocated/
	// OrderPartiallyAllocated/OrderRepromised onto
	// warehouse.order-management.events. Left exactly as-is.
	writer := kafkaadapter.NewWriter(brokers...)
	integration := kafkaadapter.NewPublisher(writer)

	// Analytics encoder/writer: forwards the full report-input event set
	// onto the SEPARATE warehouse.order-management.analytics topic for
	// the data product (ADR-0006). It enriches each event with its
	// process path via the order repo. A single OLTP event stream fans
	// out to both.
	analytics := kafkaadapter.NewAnalyticsPublisher(brokers, orders, uuid.NewString)

	logger.Info("event publisher configured", "publisher", "kafka",
		"integration_topic", kafkaadapter.Topic, "analytics_topic", kafkaadapter.AnalyticsTopic, "brokers", brokers)

	uow := postgres.NewUnitOfWork(pool)
	outboxPublisher := postgres.NewOutboxPublisher(pool, integration, analytics)
	sink := kafkaadapter.NewRelaySink(brokers...)
	maxAttempts := nonNegativeIntEnv(outboxMaxAttemptsEnv, defaultOutboxMaxAttempts, logger)
	relay := postgres.NewOutboxRelay(pool, sink, logger,
		postgres.WithInterval(durationEnv("OUTBOX_RELAY_INTERVAL", time.Second, logger)),
		postgres.WithMaxAttempts(maxAttempts))
	logger.Info("event publisher configured (transactional outbox)",
		"integration_topic", kafkaadapter.Topic, "analytics_topic", kafkaadapter.AnalyticsTopic,
		"outbox_max_attempts", maxAttempts)

	closeAll := func() {
		if err := sink.Close(); err != nil {
			logger.Error("error closing relay sink", "error", err)
		}
		if err := analytics.Close(); err != nil {
			logger.Error("error closing analytics kafka writer", "error", err)
		}
		if err := writer.Close(); err != nil {
			logger.Error("error closing kafka writer", "error", err)
		}
		closeRepos()
	}

	return outboxPublisher, uow, relay, closeAll, nil
}
