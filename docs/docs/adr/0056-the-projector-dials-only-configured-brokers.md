---
id: 0056-the-projector-dials-only-configured-brokers
slug: /adr/0056-the-projector-dials-only-configured-brokers
title: "0056. The projector dials only configured brokers"
sidebar_label: "56. Projector dials configured brokers only"
sidebar_position: 56
description: "ADR 0056 — KAFKA_BROKERS is mandatory for cmd/order-projector: the analytics writer no longer defaults to localhost:9092, and a broker-less boot is refused before telemetry or any dial by an error naming the variable, exactly as ADR 0055 made cmd/order's Kafka publisher refuse."
---

# 0056. The projector dials only configured brokers

## Status

Accepted (2026-11-28). **Extends [ADR 0055](./0055-postgres-and-kafka-are-the-only-runtime.md)**
("Postgres and Kafka are the only runtime") from `cmd/order`'s publisher to
`cmd/order-projector`; that record's body is not rewritten and its index row
carries a pointer here. Mirrors inventory-storage's ADR 0042, whose projector
already refuses a broker-less boot. No API, schema or event contract changes.

## Context

ADR 0055 removed the silent `localhost:9092` default from every publisher path
of `cmd/order` (`errKafkaPublisherNeedsBrokers`, `cmd/order/kafka.go`), but
`cmd/order-projector` — the analytics writer and sole consumer of
`warehouse.order-management.analytics` (ADR 0006) — kept its own:
`strings.Split(getenv("KAFKA_BROKERS", "localhost:9092"), ",")`. A pod or a
local run without the variable came up "healthy", passed `/healthz`, ran its
migrations and then sat on a broker nobody had configured, so the Order Funnel
read model stayed empty or stale with nothing in the logs naming the cause.
The cluster was unaffected (`projector-deployment.yaml` renders
`KAFKA_BROKERS` from `kafka.brokers`); this was the developer and
misconfigured-deployment path, which is precisely the shape ADR 0055 refused.

## Decision

- **`KAFKA_BROKERS` is mandatory for `cmd/order-projector`.** `run()` calls
  `validateBootEnv()` BEFORE telemetry, the admin listener or any dial. The
  variable is read the way `cmd/order` reads it (whitespace trimmed, empty
  entries dropped), so a blank or comma-only value is unset. The refusal
  names the variable: `order-projector requires KAFKA_BROKERS: there is no
  default broker list (the analytics topic is its only input; ADR 0056)`.
  There is no default broker list.
- **`ANALYTICS_DATABASE_URL` is checked by the same function, first.** Its
  message is unchanged; its refusal now also happens before telemetry
  instead of after it.
- Nothing else moves: the consumer group (`order-management-analytics`), the
  topic, the FirstOffset replay and the boot retry of the migrations and the
  ping (ADR 0033) are untouched.
- `cmd/mcp`, `cmd/a2a` and `cmd/order-reports` dial no Kafka and carry no such
  default; nothing changes for them.

## Consequences

- A deployment or local run that forgets the variable exits at boot with a
  message naming `KAFKA_BROKERS`; the crash-looping pod's log says exactly
  what to fix.
- `cmd/order-projector/runtime_refusal_test.go` pins it: `run()` without
  brokers (and with blank or comma-only ones) refuses in milliseconds, never
  reaching telemetry or a dial.
- Through the chart nothing changes: the projector Deployment already renders
  `KAFKA_BROKERS` from `kafka.brokers` whenever `analytics.enabled` is true.
