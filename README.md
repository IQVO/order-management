# Order Management

[![CI](https://github.com/IQVO/order-management/actions/workflows/ci.yml/badge.svg?branch=develop)](https://github.com/IQVO/order-management/actions/workflows/ci.yml?query=branch%3Adevelop) [![coverage gate](https://img.shields.io/badge/coverage%20gate-90%25-brightgreen)](https://github.com/IQVO/order-management/blob/develop/Makefile) [![Go](https://img.shields.io/badge/go-1.26.10-00ADD8?logo=go&logoColor=white)](https://github.com/IQVO/order-management/blob/develop/go.mod) [![release](https://img.shields.io/github/v/release/IQVO/order-management?sort=semver)](https://github.com/IQVO/order-management/releases) [![docs](https://img.shields.io/badge/docs-iqvo.github.io-blue)](https://iqvo.github.io/order-management/) [![license](https://img.shields.io/badge/license-MIT-blue)](https://github.com/IQVO/order-management/blob/develop/LICENSE)

Order intake, allocation, promise-date calculation, and release — the
missing upstream Open Host Service for the `warehouse-systems` fleet
(`inventory-storage`, `wes-work-planning`, `fulfillment-execution`,
`process-path-management`, `network-fulfillment`, and the rest of the fleet).

This context owns **Order** and **OrderLine** as first-class, validated
aggregates — closing a gap where "an order" was previously just an
unowned, unvalidated string (`OrderRef` / `DemandRef` / `Reference`)
threaded independently through three other services.

## Disclaimer

This project is a domain-driven design study. It is not associated with,
endorsed by or affiliated with any company, and it uses no company's code,
data, logos or trademarks. All names, figures and examples are illustrative
or synthetic.

## Documentation

The full documentation site is published at
**https://iqvo.github.io/order-management/** (built from `docs/` on every
push to `main`). The pages, as Markdown in this repository:

| Area | Pages |
| --- | --- |
| Overview | [Introduction](docs/docs/overview/introduction.md) · [Architecture](docs/docs/overview/architecture.md) · [Quickstart](docs/docs/overview/quickstart.md) |
| Operations | [Configuration](docs/docs/operations/configuration.md) · [Runbook](docs/docs/operations/runbook.md) · [Observability](docs/docs/operations/observability.md) · [Troubleshooting](docs/docs/operations/troubleshooting.md) |
| Development | [Testing](docs/docs/development/testing.md) |
| Ecosystem | [Integration contracts](docs/docs/ecosystem/integration.md) · [Context map](docs/docs/ecosystem/context-map.md) |
| Domain-Driven Design | [Subdomain classification](docs/docs/ddd/subdomain-classification.md) · [Use cases](docs/docs/ddd/use-cases.md) · [Domain events](docs/docs/ddd/domain-events.md) · [DDD artifacts](docs/docs/ddd/ddd-artifacts.md) |
| AI ecosystem | [MCP tools](docs/docs/mcp/tools.md) · [MCP governance charter](docs/docs/mcp/governance-charter.md) |
| A2A | [A2A inbound adapter (ADR 0046)](docs/docs/adr/0046-a2a-inbound-adapter.md) |
| Analytics | [Order Funnel & Allocation Health](docs/docs/analytics/order-funnel-report.md) |
| API | [API reference overview](docs/docs/api-reference/overview.md) (generated from `apis/openapi.yaml`) |
| Decisions | [ADR index](docs/docs/adr/about.md) |

## Bounded-context boundary (read this first)

This service is a **pure HTTP consumer** of `inventory-storage`'s
already-published REST API (reservations) and
integrates with the rest of the fleet only through published Kafka events:
it announces release to `wes-work-planning`
([ADR 0005](docs/docs/adr/0005-choreographed-release-via-kafka.md)) and
consumes capability, CPT-schedule, capacity and fulfillment facts from
`process-path-management`, `wes-work-planning` and `fulfillment-execution`
(ADR 0013–0018), plus — opt-in — `warehouse-planning`'s capacity plans
([ADR 0031](docs/docs/adr/0031-consume-warehouse-planning-capacity-plans.md))
and `product-master`'s product classifications, kept in a local copy that
order intake reads
([ADR 0036](docs/docs/adr/0036-product-classification-local-copy.md)).
`network-fulfillment` calls it over HTTP to raise held,
deadline-constrained orders
([ADR 0020](docs/docs/adr/0020-network-originated-demand-hold-and-deadline-feasibility.md)).
It imports no Go code from any sibling repository and has no write access
to their internal aggregates (`Reservation`, `WorkPool`, etc.) — only to
their published, versioned contracts.

This build is **100% additive** from those services' point of view: neither
repository is modified at all. See
[ADR 0002](docs/docs/adr/0002-http-consumer-of-inventory-and-wes-not-shared-code.md).

## Architecture

Hexagonal (ports & adapters), with a strict inward-only dependency rule —
**domain depends on nothing; application depends on domain; adapters depend
on application/domain** — identical in shape to the other Go services in
the fleet. See
[ADR 0001](docs/docs/adr/0001-hexagonal-ports-and-adapters.md).

```
cmd/order/                        OLTP service composition root
cmd/mcp/                          read-only MCP server (ADR 0010)
cmd/a2a/                          read-only A2A agent (JSON-RPC over HTTP, Agent Card at /.well-known/agent-card.json; ADR 0046)
cmd/order-projector/              analytics writer (ADR 0006)
cmd/order-reports/                analytics read API (ADR 0006)
internal/
  domain/
    order/                        Order aggregate, OrderLine, statuses,
                                  invariants, PromisePolicy (+ LeadTimePolicy
                                  fallback), PathSelectionPolicy
    processpath/                  process-path definitions
    releaseconfirmation/          Confirmation process manager: PENDING ->
                                  CONFIRMED / UNCONFIRMED (ADR 0043); not
                                  part of the Order aggregate
    shared/                       OrderId, SKU, PathId, domain events, errors
  application/
    ports/                        OUT: OrderRepo, EventPublisher, UnitOfWork,
                                  Clock, OrderMetrics,
                                  InventoryReservationClient,
                                  ProcessPathCatalogue, CPTScheduleCache,
                                  PathCapacity, ProductClassificationLookup,
                                  RepromiseProcessedEvents,
                                  PlannedCapacityRepo,
                                  PlannedCapacityProcessedEvents,
                                  ProductClassificationCopy,
                                  ProductClassificationProcessedEvents,
                                  ReleaseConfirmations,
                                  ReleaseConfirmationProcessedEvents,
                                  ReleaseConfirmationMetrics
    usecases/                     ReceiveOrder (allocates+releases
                                  implicitly), RetryAllocation (retries+
                                  releases), ReleaseHeldOrder, CancelOrder,
                                  GetOrder, RepromiseOrder (Kafka-driven),
                                  ApplyPlannedCapacity (Kafka-driven),
                                  GetPlannedCapacity, OrderCapacityConstraints,
                                  ApplyProductClassification (Kafka-driven),
                                  ConfirmRelease (Kafka-driven) and
                                  FlagUnconfirmedReleases (housekeeping
                                  sweep), both ADR 0043
  adapters/
    inbound/http/                 chi handlers, DTOs, RFC 7807 error mapping,
                                  Idempotency-Key middleware, /readyz gate
    inbound/kafka/                re-promise consumer (warehouse.fulfillment.events),
                                  planned-capacity consumer
                                  (warehouse.warehouse-planning.events),
                                  product-classification consumer
                                  (warehouse.product-master.events),
                                  release-confirmation consumer
                                  (warehouse.work-planning.events, ADR 0043;
                                  off by default),
                                  analytics consumer (cmd/order-projector)
    inbound/mcp/                  MCP tools
    inbound/a2a/                  A2A skills: order_status, promise_health (both reads; ADR 0046)
    kafka/cloudevents/            the only CloudEvents 1.0 New/Decode helper
    outbound/inventorystorage/    POST /reservations, DELETE /reservations/{id}
    outbound/productclassificationcopy/ local copy of product-master
                                  classifications (Postgres, mandatory —
                                  ADR 0055) + permissive lookup (ADR 0036)
    outbound/kafkacatalog/, kafkacptschedule/, kafkapathcapacity/
                                  capability caches (PATH_CATALOGUE_SOURCE=kafka)
    outbound/pathcapacity/        "unknown capacity" default
    outbound/postgres/            pgxpool repo, transactional outbox + relay,
                                  housekeeping sweeper, golang-migrate runner
    outbound/memory/              in-memory repo + clocks for tests only
                                  (no cmd/ binary imports it, ADR 0055)
    outbound/events/              log publisher (default, EVENT_PUBLISHER=log)
    outbound/system/              the wall clock the binaries use
    outbound/kafka/               integration + analytics publishers
                                  (EVENT_PUBLISHER=kafka)
    outbound/analyticsstore/      analytics projection + report queries
    outbound/telemetry/           OpenTelemetry (OTLP) metrics and traces
  analytics/report/               analytical read model (depends on nothing internal)
migrations/                       golang-migrate SQL files (+ analytics/)
apis/openapi.yaml, asyncapi.yaml  REST and Kafka contracts
apis/openapi-reports.yaml         REST contract of cmd/order-reports (ADR 0039)
docs/docs/adr/                    Architecture Decision Records
```

The domain layer is pure Go: no `chi`, no `pgx`, no `net/http`. The
order-level `Status` is **derived from the line statuses on every read** and
is never stored, so it cannot drift out of sync with the lines it
summarises.

## Business rules worth knowing before you read the code

- **BR2 — fail closed on ambiguity.** A `409` from inventory-storage's
  `POST /reservations` is the business fact "no usable stock" and backorders
  that one line. A transport failure, a 5xx, or any other non-2xx is *not* a
  business fact: the allocation pass fails and nothing is silently
  marked backordered.
- **BR3 — ship-complete by default.** `allowPartialShipment` defaults to
  `false`: any backordered line holds the WHOLE order back from release until
  `RetryAllocation` clears it. `RetryAllocation` is the only route from
  `Backordered` back to `Allocated`.
- **BR6 — the cancellation boundary is release.** Cancelling is legal only
  while no line is `Released` or `Shipped`; the boundary is checked *before* any
  reservation is revoked. See
  [ADR 0004](docs/docs/adr/0004-cancellation-boundary-at-release.md), including
  its documented known gap.

BR2/BR3 are written up in
[ADR 0003](docs/docs/adr/0003-ship-complete-default-and-fail-closed-allocation.md).

## Running locally

### 1. With Postgres (the only runtime)

There is no in-memory mode (ADR 0055): `DATABASE_URL` is mandatory and a
boot without it fails immediately, naming the variable:

```bash
go run ./cmd/order
# {"level":"ERROR","msg":"service exited with error","error":"DATABASE_URL is required: order-management runs on real Postgres only (no in-memory mode; ADR 0055)"}
```

Start a disposable Postgres first:

```bash
docker compose up -d postgres          # Postgres 16 on localhost:5434

export DATABASE_URL='postgres://order:order@localhost:5434/order?sslmode=disable'
go run ./cmd/order                     # migrations run automatically at startup
```

Migrations live in `migrations/` and are applied by `golang-migrate` on boot;
there is no separate migrate step to remember.

### 2. Wired to the real Supplier

The outbound inventory-storage reservation client defaults to **permissive
(no-op) mode**, so tests and CI never reach the network. (Product
classification is no longer read from inventory-storage: it comes from a
local copy of product-master's events, `PRODUCT_CLASSIFICATION_MODE=kafka`,
ADR 0036.) For reservations,
permissive does *not* mean fail-open: allocating real stock must never
appear to succeed against a no-op, so a permissive client refuses the
operation with a clear `downstream-not-configured` problem. Only `http` mode is suitable
for a real integration test or deployment:

```bash
export INVENTORY_STORAGE_MODE=http
export INVENTORY_STORAGE_BASE_URL=http://localhost:8080
export HTTP_ADDR=:8082
go run ./cmd/order
```

Release no longer calls any Supplier synchronously — see
[Kafka integration](#kafka-integration) below.

### Configuration

| Variable | Default | Purpose |
| --- | --- | --- |
| `HTTP_ADDR` | `:8080` | Listen address. |
| `DATABASE_URL` | *(none — **required**, ADR 0055)* | Postgres DSN. A boot without it fails naming the variable; the `Idempotency-Key` middleware, outbox and sweeper are always on. |
| `MIGRATIONS_DATABASE_URL` | `DATABASE_URL` | Direct (non-PgBouncer) DSN used only by the migration step (ADR 0029). |
| `MIGRATIONS_PATH` | `migrations` | golang-migrate source directory. |
| `DEFAULT_SITE_ID` | `site-1` | Site whose CPT schedule the promise uses for an order without a `fulfillmentSiteId` (ADR 0014); an order that carries one is promised at its own site (ADR 0047). |
| `INVENTORY_STORAGE_MODE` | `permissive` | `http` or `permissive`. |
| `INVENTORY_STORAGE_BASE_URL` | *(unset)* | Required when mode is `http` (reservations only). |
| `PRODUCT_CLASSIFICATION_MODE` | `permissive` | `kafka` or `permissive` — where path-selection eligibility gets a SKU's handling tags (ADR 0016/0036). `kafka` keeps a local copy of product-master's `ProductClassified` events; `permissive` treats every SKU as unclassified. Both fail open for an unknown SKU. `http` was removed and **fails boot** (ADR 0036). |
| `PRODUCT_CLASSIFICATION_CONSUMER_GROUP` | *(unset)* | Stable consumer group of the classification copy's consumer on `warehouse.product-master.events`; **required** when `PRODUCT_CLASSIFICATION_MODE=kafka` (ADR 0036). |
| `PATH_CATALOGUE_SOURCE` | `none` | `kafka` enables the process-path catalogue, CPT-schedule and path-capacity caches that drive the capability-derived promise (ADR 0013–0015); `none` ⇒ lead-time promise only. |
| `EVENT_PUBLISHER` | `log` | `log` (default, structured-log publisher; needs no broker) or `kafka` — forwards `OrderAllocated`/`OrderPartiallyAllocated`/`OrderRepromised` to the integration topic **and** fans every domain event out to the analytics topic (ADR 0006). `kafka` always goes through the transactional outbox (`outbox_events` + in-process relay, ADR 0022) and **requires `KAFKA_BROKERS`**: a boot without it fails naming both variables before any dial (ADR 0055). There is no outbox-less direct publish path. |
| `KAFKA_BROKERS` | *(unset — no default broker list)* | Comma-separated broker addresses; there is no default broker list. **Required** with `EVENT_PUBLISHER=kafka` (ADR 0055) and by `cmd/order-projector` (ADR 0056): a boot without it fails naming the variable before any dial. When unset, the re-promise consumer does not run (a WARN at boot); when set, `cmd/order` runs it (ADR 0018) and, if enabled, the planned-capacity consumer (ADR 0031) and the release-confirmation consumer (ADR 0043); also required by `PRODUCT_CLASSIFICATION_MODE=kafka` (ADR 0036) and `RELEASE_CONFIRMATION_MODE=kafka`. |
| `OUTBOX_RELAY_INTERVAL` | `1s` | Outbox relay poll interval (ADR 0022). |
| `HOUSEKEEPING_INTERVAL` | `1h` | Sweeper period; `0` disables it (ADR 0032). It also paces the release-confirmation timeout sweep (ADR 0043): with the default a line is flagged up to 1h15m after release, so set about `5m` when `RELEASE_CONFIRMATION_MODE=kafka`. |
| `IDEMPOTENCY_KEY_TTL` | `24h` | Age after which `idempotency_keys` rows are swept (ADR 0032). |
| `OUTBOX_RETENTION` | `168h` | Age after which PUBLISHED `outbox_events` rows are swept (ADR 0032). |
| `RELEASE_CONFIRMATION_MODE` | `off` | `off` or `kafka` (anything else fails boot). `kafka` opens a `PENDING` `release_confirmations` row per released line and runs a consumer of wes-work-planning's `WorkUnitCreated` that confirms it (ADR 0043). Available, off by default: `off` changes nothing. Needs `DATABASE_URL`, `KAFKA_BROKERS`, `EVENT_PUBLISHER=kafka` and the consumer group below, or boot fails naming the missing one. |
| `RELEASE_CONFIRMATION_CONSUMER_GROUP` | *(unset)* | Stable consumer group of that consumer on `warehouse.work-planning.events`; **required** when the mode is `kafka`, no default on purpose (ADR 0043). |
| `RELEASE_CONFIRMATION_TIMEOUT` | `15m` | A `PENDING` line older than this becomes `UNCONFIRMED` in the housekeeping sweep and raises the analytics-only `OrderReleaseUnconfirmed`; `0` disables the sweep (ADR 0043). |
| `RELEASE_CONFIRMATION_RETENTION` | `168h` | Age (by `confirmed_at`) after which `CONFIRMED` rows are swept; `0` keeps them. `PENDING` and `UNCONFIRMED` rows are never swept (ADR 0043). |
| `OUTBOUND_SHIPPING_CONSUMER_MODE` | `off` | `off` or `kafka` (anything else fails boot). `kafka` runs a consumer of outbound-shipping's `ShipmentConfirmed` (the named orders' `Released` lines become `Shipped`) and `PackageMissedLoad` (an order-wide re-promise) on `warehouse.outbound-shipping.events` (ADR 0051). Available, off by default: `off` changes nothing. Needs `KAFKA_BROKERS`, `DATABASE_URL` and the consumer group below, or boot fails naming the missing one. |
| `OUTBOUND_SHIPPING_CONSUMER_GROUP` | *(unset)* | Stable consumer group of that consumer; **required** when the mode is `kafka`, no default on purpose (ADR 0051). |
| `PLANNED_CAPACITY_CONSUMER_GROUP` | *(unset)* | Stable consumer group for warehouse-planning's capacity plans; unset ⇒ the feature is off and `GET /planned-capacity` is not registered (ADR 0031). |
| `PLANNED_CAPACITY_SITE_ID` | `DEFAULT_SITE_ID` | Site whose planned-capacity windows annotate an order without a `fulfillmentSiteId` (ADR 0031); an order that carries one is matched on its own site (ADR 0047). A plan matches that site by its `site_id` when it has one, else by its `location` (ADR 0053). |
| `DEMAND_PROJECTION_SITE_ID` | *(unset)* | Static demand-site scope for the additive, PII-free `SiteSkuDemandChanged` integration event (keyed `<order_id>/line/<line_no>`, assignment_version `static-site-v1`); unset ⇒ the projection is off for orders without a caller-assigned `fulfillmentSiteId` (ADR 0035); an order that carries one projects to its own site, `order-site-v1` (ADR 0044). |
| `CORS_ALLOWED_ORIGINS` | `http://localhost:5173,http://localhost:5181` | Console / MFE origins (ADR 0007). |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | `localhost:4317` | OTLP/gRPC endpoint for metrics and traces (ADR 0009); there is no `/metrics` scrape route. |
| `OTEL_SERVICE_NAME` | `order-management` | Service name on telemetry (per binary: `order-management-mcp`, `order-management-a2a`, `order-projector`, `order-reports`). |
| `SERVICE_VERSION`, `ENVIRONMENT` | `dev`, `local` | OpenTelemetry resource attributes. |
| `ANALYTICS_DATABASE_URL` | *(unset)* | Analytical Postgres DSN. **Required** by `cmd/order-projector` (writer) and `cmd/order-reports` (read-only reader) and `cmd/a2a` (read-only DSN; `promise_health` has no empty-store mode); optional for `cmd/mcp` (`get_promise_health` reports empty KPIs without it); never read by the OLTP binary. |
| `ANALYTICS_MIGRATIONS_PATH` | `migrations/analytics` | Analytical golang-migrate source directory (writer only). |
| `ADMIN_ADDR` | `:8091` | `cmd/order-projector` admin/health listen address. |
| `MCP_ADDR` | `:8090` | `cmd/mcp` listen address. |
| `A2A_ADDR` | `:8093` | `cmd/a2a` listen address. |
| `A2A_AGENT_URL` | *(unset)* | **Required** by `cmd/a2a`: the absolute http(s) URL of its JSON-RPC endpoint, advertised on the Agent Card (the chart defaults it to the in-cluster Service DNS). |
| `PROMISE_DEFAULT_LEAD_TIME` | `48h` | Lead-time fallback promise for any unlisted path. |
| `PROMISE_PATH_LEAD_TIMES` | *(unset)* | Per-path overrides, e.g. `pick=24h,singles=6h`. |
| `LOG_LEVEL` | `info` | `debug` \| `info` \| `warn` (or `warning`) \| `error`, case-insensitive. |
| `SHUTDOWN_DRAIN_DELAY` | `5s` | Graceful shutdown: wait this long after `/readyz` flips to not-ready, before closing the listener (ADR 0025 §8). `0` disables. |

## Kafka integration

Per [ADR 0005](docs/docs/adr/0005-choreographed-release-via-kafka.md),
release is no longer a synchronous HTTP call to `wes-work-planning`. It is
announced as a Kafka integration event, which that service (or any other
subscriber) consumes independently:

- **Topic:** `warehouse.order-management.events`
- **Forwarded events:** `OrderAllocated`, `OrderPartiallyAllocated`,
  (ADR 0018) `OrderRepromised`, and (ADR 0035) the additive, PII-free
  `SiteSkuDemandChanged` projection — every other domain event
  (`OrderReceived`, `OrderLineAllocated`, `OrderLineBackordered`,
  `OrderLineReleased`, `OrderReleased`, `OrderCancelled`,
  `OrderAllocationPartiallyFailed`, and (ADR 0043) `OrderReleaseUnconfirmed`)
  stays off the integration topic, mirroring `inventory-storage`'s own
  precedent of forwarding only a subset.
- **Payload (`data` field; the four line fields below are frozen, newer
  fields such as `fulfillment_class` and `promise_cpt_id`/`promise_basis`/
  `promise_cutoff_at` are additive — see `apis/asyncapi.yaml`):**

  ```json
  {
    "order_id": "ord-a1b2c3d4-0000-0000-0000-000000000001",
    "promise_date": "2026-08-27T09:00:00Z",
    "lines": [
      {"line_no": 1, "sku": "SKU-1", "path_id": "pick", "gift_wrap": false}
    ]
  }
  ```

- **Opt-in, off by default.** Set `EVENT_PUBLISHER=kafka` **and**
  `KAFKA_BROKERS` to publish for real: there is no default broker list,
  and a boot with `EVENT_PUBLISHER=kafka` but no brokers fails naming both
  variables (ADR 0055); the default `log` publisher requires no broker at
  all, so `go test ./...` and local runs are unaffected either way.
- **Local broker:** the fleet runs one Kafka broker inside the k3s
  cluster, reachable from the host at `localhost:9092` (bring it up with
  warehouse-infra). The repo-local `docker-compose.kafka.yml` was retired:
  it bound the same port.
- **Fire-and-forget by default; confirmed from `WorkUnitCreated` when
  switched on.** There is still no dedicated release-confirmation reply
  *event* from `wes-work-planning`. With `RELEASE_CONFIRMATION_MODE=off`
  (the default) release stays fire-and-forget exactly as before. With
  `RELEASE_CONFIRMATION_MODE=kafka`
  ([ADR 0043](docs/docs/adr/0043-release-confirmation-from-workunitcreated.md),
  gap OM-0005) each released line gets a `PENDING` row in
  `release_confirmations`, a consumer of `wes-work-planning`'s existing
  `WorkUnitCreated` (matched by its optional `reference` and `line_no`) sets it
  `CONFIRMED`, and a line still `PENDING` after `RELEASE_CONFIRMATION_TIMEOUT`
  (default `15m`) is flagged `UNCONFIRMED` by the housekeeping sweep with one
  analytics-only `OrderReleaseUnconfirmed` event, an ERROR log
  (`release unconfirmed`) and the counter `order.release_confirmation.unconfirmed`.
  That is a fact, never an action: nothing is cancelled, re-released or
  retried. The loop is available but off by default; do not enable it before
  `wes-work-planning` ships the two fields (its ADR 0041).
- **Consumed topics:** `warehouse.process-path-management.events`
  (`ProcessPath*`, `CPTScheduleChanged`) and `warehouse.work-planning.events`
  (`PathCapacityChanged`) feed local caches when
  `PATH_CATALOGUE_SOURCE=kafka`; the same `warehouse.work-planning.events`
  topic (`WorkUnitCreated`) feeds the release-confirmation consumer when
  `RELEASE_CONFIRMATION_MODE=kafka` (ADR 0043);
  `warehouse.outbound-shipping.events` (`ShipmentConfirmed`,
  `PackageMissedLoad`) feeds the outbound-shipping consumer when
  `OUTBOUND_SHIPPING_CONSUMER_MODE=kafka` (ADR 0051, off by default);
  `warehouse.fulfillment.events`
  (`TaskCPTMissed`, `PackageManifested`) drives the re-promise consumer
  (group `order-management-repromise`) whenever `KAFKA_BROKERS` is set;
  `warehouse.warehouse-planning.events` (`CapacityPlanCreated`,
  `CapacityPlanPublished`, `CapacityShortageDetected`,
  `CapacityPlanSuperseded`) feeds the
  planned-capacity read model when `PLANNED_CAPACITY_CONSUMER_GROUP` is set
  (ADR 0031; a superseded plan becomes a terminal `SUPERSEDED` row that
  never annotates an order, ADR 0052). Poison messages on the stable-group consumers that dead-letter
  (re-promise, planned-capacity, release-confirmation) go to `<topic>.dlq`
  (ADR 0025, ADR 0043).
- **Transactional outbox.** With `EVENT_PUBLISHER=kafka`, every Kafka-bound
  event is written to `outbox_events` in the same transaction as the
  `Order` save and drained by an in-process relay
  ([ADR 0022](docs/docs/adr/0022-transactional-outbox.md)); messages are
  keyed by `OrderId` with a hash balancer
  ([ADR 0027](docs/docs/adr/0027-kafka-integration-publisher-partition-key.md)).

## Analytics data product

Per [ADR 0006](docs/docs/adr/0006-analytical-data-product.md), this service
additionally owns an **analytical read model** — the *Order Funnel & Allocation
Health* report — built from its own domain events. It is a lightweight data mesh
with **no central data platform**: a separate analytics topic, a separate
analytical database, and two extra binaries, all owned by this repo. The report
contract is documented at
[`docs/docs/analytics/order-funnel-report.md`](docs/docs/analytics/order-funnel-report.md).

- **Separate topic:** `warehouse.order-management.analytics` — distinct from the
  integration topic, so widening the report's inputs never risks an integration
  consumer. A **new** analytics publisher emits the full report-input event set
  as CloudEvents 1.0 events (keyed by `order_id`, `dataschema`
  `urn:warehouse:order-management:analytics:<Event>:v1` — see ADR 0030); the
  integration publisher is untouched. When `EVENT_PUBLISHER=kafka`, the OLTP binary fans out to both.
- **Separate analytical database:** its own `ANALYTICS_DATABASE_URL`, its own
  migrations in `migrations/analytics/`, and a **read-only role** for the reader.
- **Three processes, one writer:**
  - `cmd/order` — the OLTP binary (unchanged; fans out to the analytics topic
    when `EVENT_PUBLISHER=kafka`).
  - `cmd/order-projector` — the **only** writer. Consumes the analytics topic
    from the earliest offset, applies idempotent projections, runs the
    analytical migrations on start. Admin health on `:8091`.
  - `cmd/order-reports` — the **read-only** reader. Serves the report over REST
    on `:8092`; never writes, never migrates.

Run the writer and reader locally against the local Kafka and an analytical
database:

```bash
# The fleet's Kafka broker runs in the k3s cluster (localhost:9092);
# see the Kafka integration section. KAFKA_BROKERS has no default: the
# projector refuses to boot without it, naming the variable (ADR 0056).

export ANALYTICS_DATABASE_URL='postgres://order:***@localhost:5434/order_analytics?sslmode=disable'
export KAFKA_BROKERS=localhost:9092

# 1. The writer — consumes the analytics topic, projects into the analytical DB,
#    and runs its migrations on start.
go run ./cmd/order-projector

# 2. The reader — serves the report read-only from the analytical DB.
go run ./cmd/order-reports
# then:
curl -s 'localhost:8092/reports/funnel?from=2026-06-01T00:00:00Z&to=2026-06-02T00:00:00Z'
curl -s localhost:8092/reports/funnel/freshness

# 3. Drive an order lifecycle through the OLTP binary with kafka fan-out on,
#    and watch the report reflect it within the freshness SLA.
EVENT_PUBLISHER=kafka go run ./cmd/order
```

The report is **eventually consistent** by design — a projection of the event
stream to a freshness SLA (p95 event-to-report lag < 30s), not a real-time view.
Its promise KPIs (ADR 0019) are also exposed through the read-only MCP tool
`get_promise_health`.

## MCP server

`cmd/mcp` ([ADR 0010](docs/docs/adr/0010-mcp-inbound-adapter.md)) serves
two read-only tools over Streamable HTTP on `MCP_ADDR` (default `:8090`):
`get_order` (the `GetOrder` use case) and `get_promise_health` (the
analytics report store). There is no write tool and, since
[ADR 0012](docs/docs/adr/0012-remove-rest-mcp-bearer-auth.md), no
authentication. Every tool and A2A skill declares its agent authority
level (`com.warehouse/authority`, `L1` here — the surface is read-only),
the handler is stateless (it also answers the 2026-07-28 protocol
revision), and the server offers one resource
(`warehouse://order-management/orders/{orderId}`, the order read model)
and one prompt (`investigate_order`, the operator SOP) —
[ADR 0049](docs/docs/adr/0049-agent-authority-levels-and-complete-mcp-surface.md).

## A2A agent

`cmd/a2a` ([ADR 0046](docs/docs/adr/0046-a2a-inbound-adapter.md)) is the
Agent2Agent twin of the MCP server: the same `GetOrder` use case and analytics
report store behind two goal-shaped skills, served as JSON-RPC over HTTP on
`A2A_ADDR` (default `:8093`) at both `/` and `/a2a`, with the Agent Card at
`/.well-known/agent-card.json` and `GET /healthz` for probes. It is
**read-only**, because the MCP surface offers no write (ADR 0010): placing an
order stays `POST /orders` alone (ADR 0005). Unauthenticated, like REST and MCP
(ADR 0012).

Skills are called as a `SendMessage` data part `{"skill": "<id>", "arguments": {...}}`:

- `order_status`: `{orderId}` returns the order's status, promise date and lines.
- `promise_health`: `{from, to[, pathId]}` (RFC3339) returns the promise KPIs of
  the Order Funnel data product for the window.

Domain rejections come back in-band as an RFC 7807 `problem` with the REST
adapter's classification (`404 order-not-found`, `400 empty-order-id`, `500`);
unknown argument names are refused. Like every binary of this repo it has
no in-memory mode (ADR 0055): `DATABASE_URL`, `ANALYTICS_DATABASE_URL` and
`A2A_AGENT_URL` are mandatory. In Kubernetes the Helm chart deploys it as
`<release>-a2a` (port 8093) when `a2a.enabled=true` (default `false`; requires
`analytics.enabled=true`), with no Kafka configuration since it publishes
nothing. A2A carries delegation only; facts still leave as CloudEvents on Kafka.

## Observability

Traces and metrics are exported over OTLP/gRPC to the Collector named by
`OTEL_EXPORTER_OTLP_ENDPOINT` (a Collector is expected but never required: the
exporters are non-blocking, so with nothing listening the service still
starts, serves and shuts down normally). One server span per HTTP request via
otelchi — span names are the chi route pattern, never the raw path — plus the
OTel HTTP server metrics and the Go runtime metrics. Business metrics:
`order.orders.received` (orders accepted into the context) and the
`order.release_confirmation.*` counters over the release-confirmation stream.
Logs are structured `log/slog` JSON on stdout; relevant OTel env vars:
`OTEL_EXPORTER_OTLP_ENDPOINT`, `OTEL_SERVICE_NAME`, `SERVICE_VERSION`,
`ENVIRONMENT`, `LOG_LEVEL`.
## API

Five order endpoints, an opt-in planned-capacity read, and liveness/readiness
probes. The full contract, including the RFC 7807 error schema, is in
[`apis/openapi.yaml`](apis/openapi.yaml). The API follows the fleet REST API
guideline ([ADR 0048](docs/docs/adr/0048-adopt-fleet-rest-api-guideline.md)):
URLs are nouns (commands are transition resources, `releases` and
`allocation-retries`), **every `POST` requires an `Idempotency-Key`** and a
replay is answered with `Idempotency-Replayed: true`, and `DELETE` is
idempotent by method. `GET /planned-capacity` is a bounded read model
(`x-pagination-exempt: report`).

| Method | Path | Use case |
| --- | --- | --- |
| `POST` | `/orders` | ReceiveOrder — allocates and releases automatically. Idempotent: it requires an `Idempotency-Key` request header (ADR 0023, ADR 0048) — the middleware is always on, since `DATABASE_URL` is mandatory (ADR 0055); a request without one gets `400`. |
| `GET` | `/orders/{id}` | GetOrder |
| `POST` | `/orders/{id}/allocation-retries` | RetryAllocation — retries and releases automatically |
| `POST` | `/orders/{id}/releases` | ReleaseHeldOrder — releases an order received with `releaseOnAllocation: false` (ADR 0020) |
| `DELETE` | `/orders/{id}` | CancelOrder |
| `GET` | `/planned-capacity?site=` | GetPlannedCapacity — registered only when `PLANNED_CAPACITY_CONSUMER_GROUP` is set (ADR 0031) |
| `GET` | `/healthz` | Liveness probe |
| `GET` | `/readyz` | Readiness probe — flips to `503` first on shutdown (ADR 0025) |

The old general-purpose allocate and release verbs were removed by
[ADR 0005](docs/docs/adr/0005-choreographed-release-via-kafka.md): a caller
expresses ONE intent, placing an order, and this service internally
attempts allocation-then-release automatically, right after intake and
again on retry. The current `/releases` route is ADR 0020's opt-in hold:
`POST /orders` with `releaseOnAllocation: false` allocates and stops, and
optional `requiredShipBy` constrains the promise to a window that meets
that deadline (no `promiseDate` in the response means it cannot).

Every error response is `application/problem+json` (RFC 7807), the same shape
the other services emit.

### Curl walkthrough

**Health:**

```bash
curl -s localhost:8080/healthz
# {"status":"ok"}
```

**ReceiveOrder** — allocates and releases automatically, in the same call.
`pathId` is never part of the request (each line's path is resolved by
`PathSelectionPolicy` — the shortest-cycle-time eligible active path, or the
default `pick` when no catalogue is configured, ADR 0021);
`allowPartialShipment` defaults to `false` (ship-complete).
This route creates a NEW resource with a server-generated id, so (with
Postgres) it requires a caller-supplied `Idempotency-Key` header (ADR 0023,
ADR 0048), as does every other `POST` of this API: a retried request with the
SAME key, method, path and body replays the original response (status, body
and headers, plus `Idempotency-Replayed: true`) instead of creating a second
order; the same key with a DIFFERENT method, path or body is rejected with
`409` `idempotency-key-reused`; a missing key is rejected with `400`
`idempotency-key-required` and a key that is not 1-128 printable ASCII
characters with `400` `idempotency-key-invalid`. Only an answer that is final
for the request is stored: a 2xx, or a refusal that is a function of the
request (`FINAL`, for example `422` `non-positive-quantity`). A refusal that
depends on state that can change (`RETRYABLE`: `409` `concurrent-modification`,
`400` `unknown-process-path`, `409` `order-not-held`, ...) and every 5xx are
rolled back with the key row and never stored, so a retry under the same key
executes again (and another body under that key is a new request). Every
problem type declares its class on its catalogue entry; the table is in
[ADR 0054](docs/docs/adr/0054-idempotency-replay-classes.md).

```bash
curl -s -X POST localhost:8080/orders \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: 5f8a1e2e-....' \
  -d '{
        "allowPartialShipment": false,
        "lines": [
          {"sku": "SKU-1", "quantity": 2},
          {"sku": "SKU-2", "quantity": 1, "giftWrap": true}
        ]
      }'
# 201 Created, Location: /orders/ord-...
# Both lines allocate and release in this SAME call when inventory-storage
# has stock, so a ship-complete order typically comes back already
# Released:
# {"id":"ord-...","status":"Released","allowPartialShipment":false,
#  "promiseDate":"2026-08-27T09:00:00Z",
#  "lines":[{"lineNo":1,"sku":"SKU-1","quantity":2,"pathId":"pick",
#            "giftWrap":false,"status":"Released","reservationId":"res-..."}, ...]}
```

A `409` from inventory-storage backorders that one line instead — a
business fact, not a call failure — and, per BR3, a ship-complete order
with any backordered line stays `Backordered` and releases nothing until
an allocation retry (`POST /orders/{id}/allocation-retries`) clears it:

```bash
# {"id":"ord-...","status":"Backordered","allowPartialShipment":false,
#  "lines":[..., {"lineNo":2,"sku":"SKU-2","quantity":1,"pathId":"pick",
#                 "giftWrap":true,"status":"Backordered"}]}
```

**GetOrder:**

```bash
ORDER_ID=ord-...   # from the response above
curl -s localhost:8080/orders/$ORDER_ID
```

**RetryAllocation** — re-attempts the backordered lines and only those,
then releases whatever it newly clears:

```bash
curl -s -X POST localhost:8080/orders/$ORDER_ID/allocation-retries \
  -H 'Idempotency-Key: 9c1d7b52-....'
# 200 OK — status becomes Released (or PartiallyReleased) once every
# backorder clears and BR3 permits release
```

**CancelOrder** — revokes every allocated line's reservation, then cancels:

```bash
curl -s -i -X DELETE localhost:8080/orders/$ORDER_ID
# 204 No Content
```

Rejected by BR6 once any line has been released or shipped — which, since a
ship-complete order that allocates cleanly is released automatically
inside `POST /orders`, can happen right after intake:

```bash
curl -s -X DELETE localhost:8080/orders/$ORDER_ID
# 409 Conflict, application/problem+json
# {"type":"https://errors.order-management.warehouse-systems.dev/order-already-released",
#  "title":"Order already has released lines and can no longer be cancelled",
#  "status":409,...}
```

## Quality gate

Every `make` target mirrors a step in `.github/workflows/ci.yml`, so the same
feedback CI gives you post-push is available locally, pre-commit:

```bash
make check       # fmt-check + vet + build + lint + test -race
make check-all   # check + coverage (gate: 90% on domain + application)
```

| Target | What it runs |
| --- | --- |
| `build` | `go build ./...` |
| `vet` | `go vet ./...` |
| `fmt` / `fmt-check` | `gofmt -w .` / fail if `gofmt -l .` is non-empty |
| `lint` | `golangci-lint run ./...` (CI pins `v2.13.1`) |
| `test` | `go test ./... -race` |
| `coverage` | coverage profile + the 90% gate |

Git hooks are wired through [lefthook](https://github.com/evilmartians/lefthook)
— `pre-commit` runs fmt-check/vet/lint, `pre-push` runs `make check`. Hooks are
not tracked by git, so activate them once per clone:

```bash
brew install lefthook   # or: go install github.com/evilmartians/lefthook@latest
lefthook install
```

CI mirrors the local gate and the fleet's sensor set (same shape as
wes-work-planning's CI): **`lint`**, **`guide-lint`** (agent-guide and
harness sensors under `scripts/harness/`), **`complexity`** (gocyclo/
cyclop/gocognit/nestif/funlen only), **`test`** (+ coverage gate), **`bdd`**
(godog/Gherkin acceptance suite under `features/`), **`contract`**
(Schemathesis over `apis/openapi.yaml`, `scripts/contract-test.sh`),
**`evals-tests`** (MCP evals E1–E3), **`integration`**
(`-tags=integration` Kafka and Postgres adapter suites; every test boots its
own Testcontainers broker/database, so the job needs only Docker — no
`services:` container, no `DATABASE_URL`), **`mutation-fast`** (gremlins once per
`MUTATION_FAST_PKGS` package, `order` and `releaseconfirmation`; thresholds pinned in `.gremlins.yaml`) with the
exhaustive weekly **`mutation`** run on schedule, **`vuln`**
(govulncheck), **`api-lint`** (Spectral on `apis/openapi.yaml` and
`apis/asyncapi.yaml`), **`arch-test`** (arch-go fitness tests in
`internal/architecture/`), and **`docs-api-drift`** (regenerates the
Docusaurus API reference from the spec and fails on any drift, including
a new untracked generated page — pathspec fixed in #154),
**`web`** (MFE lint/typecheck/test/build) — plus the packaging/security/
publish jobs (`helm-lint` and `trivy-scan` on PRs into `main`;
`docker-publish` and `release` on pushes to `main`) and the advisory
scheduled **`drift`** job.

### Integration suites (Testcontainers)

Every `-tags=integration` suite is self-contained: it boots its own
throwaway container in `TestMain` — never an external `DATABASE_URL`,
never `t.Skip` — and the Postgres packages use a template-clone pattern
for speed: one container per package, every migration applied **once**
into a TEMPLATE database, then one private database per test
(`CREATE DATABASE ... TEMPLATE`, a file-level copy in milliseconds), so
isolation is total with no `TRUNCATE` bookkeeping. The suites added by
#169 cover the two shapes unit tests cannot:

- `internal/application/usecases` (`usecases_wiring_integration_test.go`)
  — the main write use cases against the real `OrderRepo`, real
  `UnitOfWork` and a buffering event publisher, wired exactly like
  `cmd/order`'s composition root: the receive → allocate → release
  lifecycle, the `Backordered` → `RetryAllocation` recovery, held intake
  followed by `CancelOrder`'s reservation revocation, and the
  Save-inside-UoW optimistic-version bracket (ADR 0024). The
  inventory-storage client is a scripted fake — the cross-context
  Supplier's own contract is exercised in its repo.
- `internal/adapters/inbound/mcp`
  (`streamable_http_integration_test.go`) — the wire contract
  (initialize, tools/list, tools/call) end-to-end over the real
  Streamable HTTP transport, the SDK's own client driving an
  `httptest.Server`, with the real Postgres-backed use cases behind it —
  including `cmd/mcp`'s two-database shape (OLTP + analytics as two
  migrated templates on one container) for `get_promise_health`.

Run them all with `make integration` — `go test -tags=integration ./...`,
the same command as the CI job. Both use `./...`, never a hand-kept package
list: the list they replaced silently omitted the two #169 suites above, so
they never ran in CI. `TestEveryIntegrationPackageRunsInCI`
(`internal/architecture/integration_coverage_fitness_test.go`) fails the
build if any `//go:build integration` package is ever again left out of the
CI job.

## Helm chart

`charts/order-management` deploys the OLTP service with optional components behind
values flags: the analytics projector and reports reader (`analytics.enabled`), the read-only MCP server (`mcp.enabled`) and the operator micro-frontend (`frontend.enabled`). Mandatory values are the Postgres secret and the Kafka
broker list; the deployed consumer-group ids and mode flags come from
`warehouse-infra`'s helm-values.

The chart is linted in CI (`helm-lint`, `chart-tests`) and its invariants are
asserted by the tests in `charts/order-management/tests/` — `render_test.sh`,
`test_service_selectors.py` (every Service selects exactly one Deployment) and
`test_kong_config.py`.
## Operator micro-frontend (`web/`)

`web/` is `order_mgmt_mfe`, this context's Module Federation remote. It talks
only to this service's own REST API and is never part of `make check`.

**Standalone development** is unchanged:

```bash
cd web && npm install && npm run dev     # http://localhost:5181
```

**Deployed to the k3s cluster**, it is built into a static bundle and served
by its own `nginx-unprivileged` pod:

```bash
cd web
docker build --build-context uikit=../../warehouse-ui-kit \
  -t warehouse/order-management-frontend:local .
```

The cluster's localhost topology separates the two kinds of traffic onto two
independent entrypoints, and neither proxies to the other:

| URL | Served by | Carries |
|---|---|---|
| `http://localhost/mfes/order-management/` | Nginx web gateway → this remote's nginx pod | HTML, JS, CSS, fonts, `remoteEntry.js` |
| `http://localhost:8000/api/order-management/` | Kong | this service's REST API |

Kong never serves frontend assets, and the Nginx gateway never proxies an API.
Enable the workload with `frontend.enabled=true` in the Helm chart; the Service
is deliberately `ClusterIP` with no Ingress/HTTPRoute, because frontend path
routing belongs to the Nginx web gateway in `warehouse-infra`.

Because one image must work in more than one environment, the remote reads its
API origin at runtime from `window.__WAREHOUSE_CONFIG__.apiOrigin` (published
by the console shell from `/config.json`) rather than baking a hostname in at
build time. A production build with no runtime config **fails loudly** instead
of silently falling back to a developer port; standalone `npm run dev` still
uses `http://localhost:8086`. See `web/src/config.ts`.

Chart invariants are asserted by:

```bash
python3 charts/order-management/tests/test_service_selectors.py
```

which proves every Service selects exactly one Deployment — the OLTP Service
must never select the frontend, analytics, MCP or A2A pods.

## Deferred

The following are **deliberately out of scope for this first pass**. They are
listed so an absence is never mistaken for an oversight — each is a decision,
not a gap someone forgot about. (Originally the "Deferred (v1)" list; items
since shipped — Helm chart, MCP adapter, Docker publishing/releases,
Kafka integration, analytics data product, and the full CI sensor set
above — have been removed from it.)

- **A dedicated release-confirmation reply event from wes-work-planning,
  and any automatic reaction to an unconfirmed release.** Still no reply
  *event*: ADR 0043 confirms a release from wes-work-planning's existing
  `WorkUnitCreated` when `RELEASE_CONFIRMATION_MODE=kafka` (available, off by
  default); otherwise this service publishes
  `OrderAllocated`/`OrderPartiallyAllocated` to Kafka fire-and-forget and never
  learns whether wes-work-planning enqueued its work. Even when the loop is on,
  a line that is never confirmed is only *flagged* (`OrderReleaseUnconfirmed`,
  an ERROR log and a counter): nothing is cancelled, re-released or retried
  automatically, because the signal has benign explanations and compensation
  would cross ADR 0004's cancellation boundary. Automatic compensation needs
  its own ADR. See
  [ADR 0005](docs/docs/adr/0005-choreographed-release-via-kafka.md) and
  [ADR 0043](docs/docs/adr/0043-release-confirmation-from-workunitcreated.md).
- **Real carrier-rate / transit-time promise.** The promise is a CPT window
  derived from fulfillment capability (ADR 0014), with `LeadTimePolicy` as the
  tagged fallback — it ends at the building's door. There is no live carrier
  integration, and no such service exists in this fleet to call.
- **Sweeping an orphaned hold (not here, by design).** Nothing in this service expires an order held with
  `releaseOnAllocation: false` that its caller never releases or cancels (ADR 0020, accepted deferral). The sweep lives in
  network-fulfillment: its `SweepOrphanedHolds` (ADR 0024 there) cancels a hold nobody decided, past `acknowledgeBy` plus a grace
  period, through `DELETE /orders/{id}`.
- **Clawing back released work on cancellation.** Documented in detail in
  [ADR 0004](docs/docs/adr/0004-cancellation-boundary-at-release.md).
- **Killing the surviving promise boundary mutants.** Done for
  2026-10-10's unit-test hardening: efficacy 93.85% -> 97.86%,
  mutant-coverage 92.20% -> 99.29%, thresholds ratcheted to 97/99. The
  three remaining survivors are accepted near-equivalents (killing them
  would pin a tie-break order the domain deliberately leaves unspecified —
  same treatment as the fleet's other documented tie-break mutants):
    - `order/path_selection.go:130` — the P95 comparator's `<` sits under
      a `!=` guard, so an exact P95 tie always falls through to the
      PathId tie-break either way;
    - `order/path_selection.go:132` — the PathId `<` boundary is only
      observable with duplicate PathIds in the candidate list, which
      violates the strict weak ordering `sort.Slice` requires;
    - `order/promise.go:75` — the slowest-line accumulation `>` vs `>=`
      only diverges when two lines share the same lead time, and either
      choice yields the same promise date.
  A fourth reported non-killer, `order/promise.go:11` (`DefaultLeadTime`'s
  `48 * time.Hour`), is a const-declaration artifact: coverage profiles
  never mark constant expressions as executed, so gremlins classifies the
  mutant NOT COVERED without running it. The absolute value is pinned by
  `TestDefaultLeadTimeGoldenValue` regardless.

### Docusaurus site

The documentation site mirrors the other `warehouse-systems` repositories'
structure (Docusaurus 3.10.2, `docusaurus-plugin-openapi-docs`/
`docusaurus-theme-openapi-docs`). It lives under `docs/`:

```bash
cd docs
npm ci
npm run clean-api-docs order && npm run gen-api-docs order   # regenerate docs/docs/api-reference/rest/
npm run typecheck
npm run build          # onBrokenLinks is 'throw'
```

All ADRs under `docs/docs/adr/` are wired into the sidebar's
"Architecture Decision Records" category alongside the `adr/about.md`
index page. `.github/workflows/docs.yml` builds and deploys the site to
GitHub Pages on every push to `main` that touches `docs/**`, publishing to
**https://iqvo.github.io/order-management/**.

## Architecture Decision Records

1. [0001 — Hexagonal (ports & adapters) architecture](docs/docs/adr/0001-hexagonal-ports-and-adapters.md)
2. [0002 — HTTP consumer of inventory-storage and wes-work-planning, not shared code](docs/docs/adr/0002-http-consumer-of-inventory-and-wes-not-shared-code.md) (partially superseded by 0005 for release)
3. [0003 — Ship-complete by default and fail-closed allocation](docs/docs/adr/0003-ship-complete-default-and-fail-closed-allocation.md)
4. [0004 — The cancellation boundary is release](docs/docs/adr/0004-cancellation-boundary-at-release.md)
5. [0005 — Choreographed release via Kafka, folded allocate-then-release, and pathId goes internal-only](docs/docs/adr/0005-choreographed-release-via-kafka.md)
6. [0006 — Analytical data product](docs/docs/adr/0006-analytical-data-product.md)
7. [0007 — Adopt the fleet micro-frontend console](docs/docs/adr/0007-adopt-fleet-micro-frontend-console.md)
8. [0008 — Fulfillment-class demand-shape classifier](docs/docs/adr/0008-fulfillment-class-demand-shape-classifier.md)
9. [0009 — Standard metrics convention](docs/docs/adr/0009-standard-metrics-convention.md)
10. [0010 — MCP inbound adapter](docs/docs/adr/0010-mcp-inbound-adapter.md)
11. [0011 — Adopt the fleet REST identity (static bearer keys, read/read-write scopes)](docs/docs/adr/0011-adopt-fleet-rest-identity.md) (superseded by 0012)
12. [0012 — Remove the REST/MCP bearer auth layer](docs/docs/adr/0012-remove-rest-mcp-bearer-auth.md)
13. [0013 — Process-path selection as a real domain policy, validated against a live catalogue](docs/docs/adr/0013-process-path-selection-as-a-domain-policy.md)
14. [0014 — The delivery promise is a CPT window derived from fulfillment capability](docs/docs/adr/0014-promise-derived-from-fulfillment-capability.md)
15. [0015 — wes-work-planning's PathCapacityChanged wired as the real PathCapacity adapter](docs/docs/adr/0015-wes-work-planning-path-capacity-changed-wired.md)
16. [0016 — Eligibility-driven process-path selection](docs/docs/adr/0016-eligibility-driven-process-path-selection.md)
17. [0017 — Per-shipment-group promising](docs/docs/adr/0017-per-shipment-group-promising.md)
18. [0018 — RepromiseOrder consumer and OrderRepromised](docs/docs/adr/0018-repromise-order-consumer-and-order-repromised.md)
19. [0019 — Promise KPIs on the Order Funnel data product](docs/docs/adr/0019-promise-kpis-on-order-funnel.md)
20. [0020 — Network-originated demand: release-on-allocation, deadline feasibility, Network promise basis](docs/docs/adr/0020-network-originated-demand-hold-and-deadline-feasibility.md)
21. [0021 — Multi-path attribute-driven routing](docs/docs/adr/0021-multi-path-attribute-driven-routing.md)
22. [0022 — Transactional outbox for dual-topic event publishing](docs/docs/adr/0022-transactional-outbox.md)
23. [0023 — Transactional Idempotency-Key middleware for POST /orders](docs/docs/adr/0023-idempotency-key-middleware.md)
24. [0024 — Optimistic concurrency (version column) for the Order aggregate](docs/docs/adr/0024-optimistic-concurrency-version-column.md)
25. [0025 — Per-dependency circuit breakers, read-only retry, Kafka DLQ, graceful shutdown](docs/docs/adr/0025-resilience-circuit-breakers-retry-dlq-shutdown.md)
26. [0026 — Per-workload HorizontalPodAutoscaler and pgxpool tuning](docs/docs/adr/0026-horizontal-autoscaling-and-pgxpool-tuning.md)
27. [0027 — Partition key (OrderId) on the integration publisher's Kafka messages](docs/docs/adr/0027-kafka-integration-publisher-partition-key.md)
28. [0028 — Send Idempotency-Key on POST /reservations](docs/docs/adr/0028-inventory-storage-reservations-idempotency-key.md)
29. [0029 — Run golang-migrate against a direct Postgres connection, not PgBouncer](docs/docs/adr/0029-migrations-direct-postgres-connection.md)
30. [0030 — CloudEvents 1.0 as the mandatory event envelope](docs/docs/adr/0030-cloudevents-mandatory-event-envelope.md)
31. [0031 — Consume warehouse-planning's capacity plans into a local planned-capacity read model](docs/docs/adr/0031-consume-warehouse-planning-capacity-plans.md)
32. [0032 — Housekeeping sweeper for idempotency keys and published outbox rows](docs/docs/adr/0032-housekeeping-sweeper-idempotency-keys-and-outbox.md)
33. [0033 — Boot-time first-dial retry, synchronous-writer BatchTimeout/acks, and DLQ topic-create retry](docs/docs/adr/0033-bootretry-and-kafka-writer-tuning.md)
34. [0034 — Raise OrderLineReleased and OrderReleased at the release transition](docs/docs/adr/0034-raise-order-line-released-and-order-released.md)
35. [0035 — SiteSkuDemandChanged — an additive, PII-free site/SKU demand projection event](docs/docs/adr/0035-site-sku-demand-projection-event.md)
36. [0036 — Product classification from a local copy of product-master events](docs/docs/adr/0036-product-classification-local-copy.md)
37. [0037 — Send the order line number (lineNo) on POST /reservations](docs/docs/adr/0037-send-line-no-on-reservations.md)
38. [0038 — The operator MFE sends an Idempotency-Key per order submission](docs/docs/adr/0038-mfe-sends-idempotency-key-per-submission.md)
39. [0039 — The reports binary's routes are a contract: apis/openapi-reports.yaml](docs/docs/adr/0039-reports-api-openapi-contract.md)
40. [0040 — The outbox relay stops claiming a row after `OUTBOX_MAX_ATTEMPTS` failures](docs/docs/adr/0040-outbox-relay-attempt-cap.md)
41. [0041 — The W3C trace context crosses the outbox in `outbox_events.headers`](docs/docs/adr/0041-trace-context-crosses-the-outbox.md)
42. [0042 — Path selection considers only paths whose intake admits customer orders](docs/docs/adr/0042-path-selection-honours-process-path-intake.md)
43. [0043 — Confirm an order-line release from WorkUnitCreated, and flag OrderReleaseUnconfirmed](docs/docs/adr/0043-release-confirmation-from-workunitcreated.md) (amends 0005's no-confirmation-loop decision)
46. [0046 — A2A inbound adapter (read-only third driving adapter)](docs/docs/adr/0046-a2a-inbound-adapter.md)
47. [0047 — An order is promised against its own fulfillment site](docs/docs/adr/0047-promise-at-the-orders-own-fulfillment-site.md) (amends 0044, 0014 step A and 0031 §5)
48. [0048 — Adopt the fleet REST API guideline](docs/docs/adr/0048-adopt-fleet-rest-api-guideline.md) (amends 0023 and 0038)
49. [0049 — Agent authority levels and the complete MCP surface](docs/docs/adr/0049-agent-authority-levels-and-complete-mcp-surface.md) (extends 0010 and 0046)
50. [0050 — OrderAllocated/OrderPartiallyAllocated carry the order's fulfillment site](docs/docs/adr/0050-allocation-events-carry-the-orders-fulfillment-site.md)
51. [0051 — Consume ShipmentConfirmed/PackageMissedLoad: the Order ships](docs/docs/adr/0051-consume-shipment-confirmed-and-package-missedload.md)

## License

MIT (or match the other repos' licensing — TBD).
