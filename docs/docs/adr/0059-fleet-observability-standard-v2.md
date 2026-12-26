---
id: 0059-fleet-observability-standard-v2
slug: /adr/0059-fleet-observability-standard-v2
title: "0059. Fleet observability standard v2"
sidebar_label: "59. Fleet observability standard v2"
sidebar_position: 59
description: "ADR 0059 — what every deployable must emit: trace-correlated logs, one HTTP chain with probes excluded, traced HTTP clients and pgxpools, Kafka producer and consumer spans, and the telemetry env on every chart component."
---

# 0059. Fleet observability standard v2

## Status

Accepted (2026-12-25). **Extends [ADR 0009](./0009-standard-metrics-convention.md)**
(metrics baseline) with the trace and log half of it, and follows
[ADR 0041](./0041-trace-context-crosses-the-outbox.md) and
[ADR 0057](./0057-the-outbox-relay-emits-the-producer-span.md). No API, event
contract, schema, migration or auth change.

## Context

An audit of the five binaries found the metrics baseline in place and these
holes: log lines carried no `trace_id`/`span_id`; `/readyz` was traced, metered
and logged; the MCP and A2A servers had no request id, request log or panic
recovery; the call to inventory-storage propagated no trace context; no pgxpool
was traced; the three replaying read-model consumers had no span; dead-letter
publishes had none; and the mcp and a2a chart components had no
`deployment.environment.name`. Order-management is the reference the other
services copy, so the standard is recorded here.

## Decision

Every deployable (long-running binary, job, server-side renderer):

1. Calls `telemetry.Setup` (OTLP/gRPC traces and metrics, W3C TraceContext and
   Baggage, runtime metrics, non-blocking, flushed on shutdown) with its own
   `OTEL_SERVICE_NAME`, `SERVICE_VERSION` and `ENVIRONMENT`. No sampler is
   hard-coded; `OTEL_TRACES_SAMPLER` applies.
2. Logs `slog` JSON to stdout at `LOG_LEVEL`, wrapped in
   `telemetry.WithTraceContext`; request and message paths use the `*Context`
   calls. No bodies, secrets or PII.
3. Serves HTTP behind `httpobs.UseObservability`: RequestID, otelchi, request
   duration and active requests, request log, Recoverer. `/healthz` and
   `/readyz` are left out of spans, metrics and logs.
4. Sends HTTP through `otelhttp.NewTransport`.
5. Gives every pgxpool an `otelpgx` tracer (no bound values) and
   `otelpgx.RecordStats`. otelpgx only adds child spans, so background polling
   (outbox relay, sweeper) produces no root spans.
6. Stores the W3C context in outbox headers at write time; emits one producer
   span per published message, dead letters included; every consumer extracts
   the context, runs inside a consumer span and records errors on it.
7. Runs each MCP tool call and A2A skill in one span that records its error.
   An unadvertised A2A skill id is reported as `unknown`.
8. Counts business outcomes as `<context>.<noun>.<verb>` behind an application
   port (ADR 0009; here `order.orders.received`).
9. Renders `OTEL_EXPORTER_OTLP_ENDPOINT`, `OTEL_SERVICE_NAME`,
   `SERVICE_VERSION` and `ENVIRONMENT` on every Go chart component.

The replaying consumers (process-path catalogue, CPT schedule, path capacity)
read their topic from the start on every boot. They open no span for that
backlog, only for messages that arrive after they have caught up, and for any
message that fails. Otherwise each restart would append thousands of spans to
traces that finished long ago.

Telemetry (logs, span status and events, `x-dlq-error`) carries no payload
values. Error text goes through `application/errdesc`, CloudEvents data is
decoded with `cloudevents.DataAs`, and every pool uses the redacting
`outbound/pgtrace` tracer, which keeps the SQLSTATE.

The frontend is static nginx with no server-side code and is out of scope.

## Consequences

- A log line, its request or message span, the SQL it ran and the call it made
  to inventory-storage share one trace id.
- `internal/architecture/observability_fitness_test.go` fails the build on an
  unwrapped JSON log handler or an untraced pgxpool.
- Span volume grows with queries and consumed messages; tune with
  `OTEL_TRACES_SAMPLER`.
