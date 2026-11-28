---
id: 0055-postgres-and-kafka-are-the-only-runtime
slug: /adr/0055-postgres-and-kafka-are-the-only-runtime
title: "0055. Postgres and Kafka are the only runtime"
sidebar_label: "55. Postgres and Kafka only"
sidebar_position: 55
description: "ADR 0055 — order-management no longer has an in-memory mode: DATABASE_URL is mandatory for every binary that stores or reads orders, the in-memory adapter fallback branches are removed from every non-test cmd/ file, and a Kafka publisher without KAFKA_BROKERS is a boot error instead of a silent localhost default. The in-memory adapters remain test doubles for *_test.go files."
---

# 0055. Postgres and Kafka are the only runtime

## Status

**Accepted** (2026-11-28). Mirrors inventory-storage's ADR 0042
("Postgres and Kafka are the only runtime", fleet decision 2026-10-19,
on that repo's develop branch). Supersedes the
optional-runtime parts of [ADR 0022](./0022-transactional-outbox.md) (the
in-memory / pool-less dev configuration its `atomically()` nil-UnitOfWork
path existed for, and the fan-out publisher that published straight to the
broker without a database), of [ADR 0010](./0010-mcp-inbound-adapter.md)
(the `cmd/mcp` "same in-memory vs Postgres OrderRepo selection as
cmd/order"), of [ADR 0031](./0031-consume-warehouse-planning-capacity-plans.md)
(the in-memory planned-capacity read model used without `DATABASE_URL`)
and of [ADR 0036](./0036-product-classification-local-copy.md) (the
in-memory classification copy "used when `DATABASE_URL` is unset"). No
API, schema or event contract changes.

## Context

Until now the binaries could boot without `DATABASE_URL`:
`buildRepoAdapters` logged `database url not configured; using in-memory
adapters` and wired the in-memory repositories, the repromise idempotency
gate, the planned-capacity read model and the product-classification copy
all fell back to in-memory implementations when the pool was nil, and
`buildKafkaPublishing` silently defaulted `KAFKA_BROKERS` to
`localhost:9092` (publishing straight to the broker, outbox-less, whenever
a pool-less run set `EVENT_PUBLISHER=kafka`). Each shape was a way to run
green without the infrastructure the service exists to use:

- **Deployments that look healthy and do nothing.** A pod without a
  database answers every request from a process-local map: data is lost
  on restart, there is no `Idempotency-Key` middleware (a nil pool skips
  it), no transactional outbox, no housekeeping sweeper and no
  `order.outbox.lag_seconds` gauge — while passing every probe.
- **Tests that cannot see real-database failures.** The in-memory adapters
  accept text Postgres rejects, and the Schemathesis `contract` job ran
  against exactly that in-memory boot, so it enforced no idempotency
  key and could not see any Postgres-backed behaviour it now exercises
  on a real `postgres:16` container.

The cluster is unaffected (every pod has a database and
`warehouse-infra` sets `EVENT_PUBLISHER=kafka` with a rendered
`KAFKA_BROKERS`) — this was the developer/runtime path only, which is
precisely why it survived for so long.

## Decision

Postgres — and Kafka wherever a binary dials it — is the only runtime for
`order-management`.

- **`DATABASE_URL` is mandatory** for `cmd/order` and `cmd/mcp` (as it
  already was for `cmd/a2a`). `run()` validates it BEFORE telemetry, the
  listener or any dial, and the error names the variable:
  `DATABASE_URL is required: order-management runs on real Postgres only
  (no in-memory mode; ADR 0055)`. `buildRepoAdapters` /
  `buildAdapters` refuse a blank value themselves, so a direct caller
  cannot get a memory boot either.
- **No in-memory fallback branches in `cmd/`.** The memory adapter
  package stays in the tree as test doubles; no non-test file under
  `cmd/**` imports it. The wall clock the binaries need moved to
  `internal/adapters/outbound/system` (mirroring inventory-storage
  post-0042), so `memory/` is imported only by `*_test.go` files. The
  planned-capacity read model, the product-classification copy, the
  repromise and shipment idempotency gates and `cmd/mcp`'s OrderRepo are
  always the Postgres adapters.
- **`EVENT_PUBLISHER=kafka` requires `KAFKA_BROKERS`.** The silent
  `localhost:9092` default and the pool-less fan-out publisher are
  removed: with a database always present, the kafka publisher is always
  the transactional outbox plus its relay. The refusal names both
  variables and happens before the database dial. The opt-in consumers
  keep their own ADR-gated rules (`PATH_CATALOGUE_SOURCE`,
  `PRODUCT_CLASSIFICATION_MODE`, `RELEASE_CONFIRMATION_MODE`,
  `OUTBOUND_SHIPPING_CONSUMER_MODE`, `PLANNED_CAPACITY_CONSUMER_GROUP`):
  this ADR retires the in-memory runtime, not those features' on/off
  switches.
- **`cmd/mcp`'s analytics read stays degradable**: an unset
  `ANALYTICS_DATABASE_URL` still yields an empty store and all-zero
  `get_promise_health` KPIs. It is a read-only reporting surface over a
  separate database, not a persistence path; only the OLTP
  `DATABASE_URL` (orders) is mandatory.
- **The `contract` job runs against a real `postgres:16` service
  container** with a mandatory `DATABASE_URL` (the service applies its
  migrations on boot and the store starts empty), a hooks file that
  gives every request a fresh `Idempotency-Key` — the middleware is now
  always on — and `--generation-allow-x00 false`, because Postgres text
  cannot hold a NUL byte.
- **`/readyz` semantics are unchanged.** It remains the ADR-0025 drain
  gate (this repo's readiness never was a dependency ping; a dependency
  outage is reported by the circuit breakers of ADR 0025, not by
  readiness).

## Consequences

- Local runs need a Postgres. The quickstart and the configuration
  reference describe only this runtime (a disposable `docker run
  postgres:16` is enough; Kafka is needed only when a consumer or the
  kafka publisher is switched on).
- A deployment that forgets the database fails loudly: the process exits
  at boot with a message naming `DATABASE_URL`, and the crash-looping
  pod's log says exactly what to fix. A kafka publisher without brokers
  fails the same way, naming `KAFKA_BROKERS`.
- Tests that need the real behaviour run on testcontainers
  (integration-tagged); fast unit and BDD tests keep the in-memory
  doubles by constructing adapters explicitly.
- The `memory` package is now imports-by-tests-only; a future
  fleet-wide sensor on `cmd/**` importing it would pass here.

## Deliberately out of scope

Recorded here so they are not mistaken for done:

- **Making the opt-in Kafka consumers always-on** (ADR 0031/0036/0043/0051
  "ships dark" switches). That is inventory-storage ADR 0042's
  always-on-consumers decision applied to this repo, a separate gap.
- **A NUL-byte-rejecting middleware** (inventory-storage ADR 0042's
  `rejectNUL`). The contract job is protected by
  `--generation-allow-x00 false`; rejecting NUL in the request path is a
  separate decision.
- **`ANALYTICS_DATABASE_URL` for `cmd/mcp`** stays optional (see above).
