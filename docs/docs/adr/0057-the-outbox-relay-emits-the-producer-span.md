---
id: 0057-the-outbox-relay-emits-the-producer-span
slug: /adr/0057-the-outbox-relay-emits-the-producer-span
title: "0057. The outbox relay emits the producer span"
sidebar_label: "57. Outbox relay emits the producer span"
sidebar_position: 57
description: "ADR 0057 — RelaySink.Send emits one kafka.publish producer span per drained outbox message, with the direct publishers' attributes and the stored trace headers as its remote parent; amends ADR 0022 §4's observable-behaviour claim."
---

# 0057. The outbox relay emits the producer span

## Status

Accepted (2026-11-28). **Amends [ADR 0022](./0022-transactional-outbox.md)**
§4 ("split Encode from Send"): that record's claim that `Publish` keeps the
pre-outbox span logic "unchanged in observable behaviour" was true of the
function and false of the service — the span stayed on a code path no
runtime selects. ADR 0022's body is not rewritten; its index row carries a
pointer here. No API, schema, event contract or header change: every Kafka
message is written byte-for-byte as before, with the headers stored on its
outbox row.

## Context

ADR 0022 split `Publisher.Publish` into `Encode` (what `OutboxPublisher`
stores) and `Publish` (Encode plus the broker write, span and all), and
introduced `OutboxRelay` → `kafka.RelaySink.Send` as the path a stored row
takes to Kafka. The producer span — `kafka.publish <topic>`, kind
`producer`, the messaging semconv attributes, the `cloudevents.event_type`
— stayed inside `Publish` and `AnalyticsPublisher.write`. But
`postgres.OutboxPublisher.Publish` only ever calls `Encode`, and
[ADR 0055](./0055-postgres-and-kafka-are-the-only-runtime.md) made
`EVENT_PUBLISHER=kafka` mean the outbox unconditionally. Neither
`outbox_relay.go` nor `relay_sink.go` referenced OpenTelemetry at all.

The result: in every deployed configuration the two `kafka.publish` spans
the operations guide documents never fired. A trace showed the HTTP
request, the Postgres work and then — nothing until a consumer's
`kafka.consume` span, parented (correctly, by design, ADR 0041) on the
request through the stored headers. The broker write itself, the one step
that can fail, lag or retry on the relay path, was invisible, and the
docs described a "direct path" that no longer existed.

The design constraint ADR 0022 §4 set on purpose still holds: the stored
headers carry the context of the **request that wrote the row**, so a
consumer parents on that request and not on a later, unrelated relay pass.
The relay must therefore emit its span without re-injecting its own
context into the message.

## Decision

- **`RelaySink.Send` starts exactly one producer span per drained message.**
  Name `kafka.publish <enc.Topic>`, kind `producer`, tracer as the direct
  publishers. The relay loop itself (`OutboxRelay.Run`, `RelayOnce`,
  `publishBatch`) gets no span: one publish span per message is the
  fleet-wide shape, and a per-pass span would only duplicate it.
- **Same attributes as the direct publisher of that topic.** The three
  publish sites (`Publisher.Publish`, `AnalyticsPublisher.write`,
  `RelaySink.Send`) build their start options from one helper
  (`producerSpanOptions`): `messaging.system=kafka`,
  `messaging.destination.name=<topic>`, `messaging.operation.name=publish`,
  `cloudevents.event_type`; `messaging.message.id` (the CloudEvents `id`)
  is set on the integration topic, where `Publisher.Publish` has always
  set it, and not on the analytics topic, where the analytics publisher
  never has. The relay reads the id from the stored value through
  `cloudevents.Decode`; a value that does not decode yields no attribute
  and the row is still sent as stored.
- **Parent = the stored headers.** `Send` runs
  `otel.GetTextMapPropagator().Extract` over `enc.Headers` (W3C
  `traceparent`/`tracestate`, `baggage`) and starts the span on the
  resulting context: the publish span hangs under the request that wrote
  the row. A row without trace headers yields a root span.
- **Headers go to the broker verbatim.** The relay never calls `Inject`:
  a consumer still parents on the original request (ADR 0022, ADR 0041,
  the D27 reference), exactly as before.
- A failed broker write is recorded on the span (`RecordError`, status
  `Error`) as the direct publishers do; the returned error string and the
  relay's `last_error` bookkeeping (ADR 0040) are unchanged.
- The direct publishers' behaviour is unchanged: same name, kind,
  attributes and attribute order, pinned by the pre-existing
  `TestPublisher_InjectsTraceContextIntoHeaders`.

## Consequences

- Every `EVENT_PUBLISHER=kafka` publish — which is every Kafka publish the
  service makes — shows a `kafka.publish <topic>` producer span under the
  request that caused it, sibling to the consumer's `kafka.consume` span,
  with the message's CloudEvents id and type on the integration topic.
  `docs/docs/operations/observability.md` names `RelaySink.Send` as the
  span's home.
- The relay's writer field is the package's `Writer` interface instead of
  `*kafkago.Writer` (as `Publisher`'s already was), so the span can be
  unit-tested against a fake writer with no broker; `NewRelaySink` still
  builds the same topic-less `*kafkago.Writer` (Hash balancer,
  `AllowAutoTopicCreation`, ADR 0027/0033 settings), and `Close` unwraps
  it as `AnalyticsPublisher.Close` does.
- Pinned by `relay_sink_test.go` with a `tracetest.SpanRecorder`: name and
  kind per topic; attributes equal to the direct publisher's recorded set
  for the same event type; the parent trace and span ids equal the stored
  `traceparent`'s (remote); no stored headers → no parent; the written
  message carries exactly the stored headers; a write error is recorded.
  Red on the unmodified relay (`relay recorded 0 spans, want 1 per drained
  message`), green with this change.
- Not changed, deliberately: the analytics publish span still carries no
  `messaging.message.id` (parity with the direct analytics publisher was
  the goal, not widening its contract — that is a separate decision), and
  the relay pass still has no span of its own.
