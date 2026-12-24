package kafka

import (
	"context"
	"errors"
	"testing"
	"time"

	kafkago "github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/claudioed/order-management/internal/adapters/kafka/cloudevents"
	"github.com/claudioed/order-management/internal/domain/shared"
)

// relayFakeWriter captures every message RelaySink asks it to write.
type relayFakeWriter struct {
	messages []kafkago.Message
	err      error
}

func (w *relayFakeWriter) WriteMessages(_ context.Context, msgs ...kafkago.Message) error {
	if w.err != nil {
		return w.err
	}
	w.messages = append(w.messages, msgs...)
	return nil
}

// relayTracing installs rec as the global tracer provider with the W3C
// trace-context + baggage propagators telemetry.Setup installs in
// production, restoring both when the test ends.
func relayTracing(t *testing.T, rec *tracetest.SpanRecorder) {
	t.Helper()
	previousTracer := otel.GetTracerProvider()
	previousPropagator := otel.GetTextMapPropagator()
	relayRecordInto(rec)
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{}, propagation.Baggage{}))
	t.Cleanup(func() {
		otel.SetTracerProvider(previousTracer)
		otel.SetTextMapPropagator(previousPropagator)
	})
}

// relayRecordInto makes rec the processor of a fresh global tracer provider.
func relayRecordInto(rec *tracetest.SpanRecorder) {
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
}

// spanAttrs flattens a span's attributes to a string map.
func spanAttrs(span sdktrace.ReadOnlySpan) map[string]string {
	attrs := map[string]string{}
	for _, attr := range span.Attributes() {
		attrs[string(attr.Key)] = attr.Value.AsString()
	}
	return attrs
}

// relayEncoded builds the outbox row's Encoded for one topic the way the
// production encoders do: a CloudEvents 1.0 structured-mode value plus the
// content-type header, followed by whatever trace headers the caller adds.
func relayEncoded(t *testing.T, topic, stream, id string, headers ...kafkago.Header) Encoded {
	t.Helper()
	event := shared.NewOrderAllocated(time.Now(), "ord-1", time.Now(), nil)
	eventType := cloudevents.Type("order", event.EventName())
	value, err := cloudevents.New(cloudevents.Spec{
		ID:        id,
		Entity:    "order",
		EventName: event.EventName(),
		Subject:   "ord-1",
		Time:      event.OccurredAt(),
		Stream:    stream,
		Version:   1,
		Data:      map[string]any{"order_id": "ord-1"},
	})
	if err != nil {
		t.Fatalf("cloudevents.New: %v", err)
	}
	return Encoded{
		Topic:     topic,
		EventType: eventType,
		Key:       []byte("ord-1"),
		Value:     value,
		Headers:   append([]kafkago.Header{cloudevents.ContentTypeHeader()}, headers...),
	}
}

// relaySend records the spans of one RelaySink.Send of enc into writer and
// returns the single recorded span.
func relaySend(t *testing.T, enc Encoded, writer *relayFakeWriter) sdktrace.ReadOnlySpan {
	t.Helper()
	rec := tracetest.NewSpanRecorder()
	relayRecordInto(rec)
	if err := (&RelaySink{writer: writer}).Send(context.Background(), enc); err != nil {
		t.Fatalf("Send returned error: %v", err)
	}
	ended := rec.Ended()
	if len(ended) != 1 {
		t.Fatalf("relay recorded %d spans, want 1 per drained message", len(ended))
	}
	return ended[0]
}

// assertRelaySpanShape pins the span's name and kind against the fleet
// convention: kafka.publish <topic>, producer.
func assertRelaySpanShape(t *testing.T, span sdktrace.ReadOnlySpan, topic string) {
	t.Helper()
	if span.Name() != "kafka.publish "+topic {
		t.Errorf("span name = %q, want %q", span.Name(), "kafka.publish "+topic)
	}
	if span.SpanKind() != trace.SpanKindProducer {
		t.Errorf("span kind = %v, want producer", span.SpanKind())
	}
}

// assertSameAttributesAsDirect pins that the relay span carries exactly the
// direct publisher's attribute set for the topic. messaging.message.id is
// the message's own CloudEvents id, so it is compared by rule rather than
// by value (the direct publisher mints a fresh id per call): present with
// wantID when the direct publisher sets one, absent when it does not.
func assertSameAttributesAsDirect(t *testing.T, direct, relay sdktrace.ReadOnlySpan, wantID string) {
	t.Helper()
	want, got := spanAttrs(direct), spanAttrs(relay)
	wantHasID := wantID != ""
	if _, ok := want["messaging.message.id"]; ok != wantHasID {
		t.Fatalf("test setup: direct publisher has messaging.message.id=%v, want %v", ok, wantHasID)
	}
	gotID, gotHasID := got["messaging.message.id"]
	delete(want, "messaging.message.id")
	delete(got, "messaging.message.id")
	if len(got) != len(want) {
		t.Errorf("relay attributes = %v, want the direct publisher's %v", got, want)
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("attribute %s = %q, want %q (the direct publisher's)", k, got[k], v)
		}
	}
	if gotHasID != wantHasID {
		t.Errorf("relay span has messaging.message.id=%v, want %v (as the direct publisher)", gotHasID, wantHasID)
	}
	if wantHasID && gotID != wantID {
		t.Errorf("messaging.message.id = %q, want the message's CloudEvents id %q", gotID, wantID)
	}
}

// assertHeadersVerbatim pins that the broker write carries exactly the
// stored headers, in order: the relay never re-injects its own span.
func assertHeadersVerbatim(t *testing.T, got, want []kafkago.Header) {
	t.Helper()
	if len(got) != len(want) {
		t.Errorf("written headers = %v, want the stored %v", got, want)
	}
	for i := range want {
		if i >= len(got) || got[i].Key != want[i].Key || string(got[i].Value) != string(want[i].Value) {
			t.Errorf("written header[%d] = %+v, want the stored %+v", i, got[i], want[i])
		}
	}
}

// assertRemoteParent pins that parent is a remote context with the stored
// traceparent's trace and span ids.
func assertRemoteParent(t *testing.T, parent trace.SpanContext, traceID trace.TraceID, spanID trace.SpanID) {
	t.Helper()
	if !parent.IsValid() || !parent.IsRemote() {
		t.Fatalf("span parent = %v (valid=%v remote=%v), want a remote parent", parent, parent.IsValid(), parent.IsRemote())
	}
	if parent.TraceID() != traceID {
		t.Errorf("parent trace id = %s, want the stored traceparent's %s", parent.TraceID(), traceID)
	}
	if parent.SpanID() != spanID {
		t.Errorf("parent span id = %s, want the stored traceparent's %s", parent.SpanID(), spanID)
	}
}

// TestRelaySink_EmitsProducerSpan proves the outbox relay emits, per drained
// message, the producer span the direct publisher of that topic emits
// (ADR 0057): same name, producer kind, and the same messaging attribute set.
func TestRelaySink_EmitsProducerSpan(t *testing.T) {
	const cloudEventsID = "7f1c2d3e-0000-4000-8000-000000000001"
	cases := []struct {
		name     string
		topic    string
		stream   string
		hasMsgID bool
		direct   func(ctx context.Context, w *relayFakeWriter, enc Encoded) error
	}{
		{
			name:     "integration topic",
			topic:    Topic,
			stream:   cloudevents.StreamEvents,
			hasMsgID: true,
			direct: func(ctx context.Context, w *relayFakeWriter, _ Encoded) error {
				return NewPublisher(w).Publish(ctx, shared.NewOrderAllocated(time.Now(), "ord-1", time.Now(), nil))
			},
		},
		{
			name:   "analytics topic",
			topic:  AnalyticsTopic,
			stream: cloudevents.StreamAnalytics,
			direct: func(ctx context.Context, w *relayFakeWriter, enc Encoded) error {
				return (&AnalyticsPublisher{Writer: w}).write(ctx, enc.EventType, string(enc.Key), enc.Value)
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			enc := relayEncoded(t, tc.topic, tc.stream, cloudEventsID)

			// The direct publisher's span for the same event type is the reference.
			directRec := tracetest.NewSpanRecorder()
			relayTracing(t, directRec)
			if err := tc.direct(context.Background(), &relayFakeWriter{}, enc); err != nil {
				t.Fatalf("direct publish returned error: %v", err)
			}
			direct := directRec.Ended()
			if len(direct) != 1 {
				t.Fatalf("direct publisher recorded %d spans, want 1", len(direct))
			}

			writer := &relayFakeWriter{}
			relay := relaySend(t, enc, writer)
			if len(writer.messages) != 1 || writer.messages[0].Topic != tc.topic {
				t.Fatalf("written messages = %+v, want one on %s", writer.messages, tc.topic)
			}

			assertRelaySpanShape(t, relay, tc.topic)
			wantID := ""
			if tc.hasMsgID {
				wantID = cloudEventsID
			}
			assertSameAttributesAsDirect(t, direct[0], relay, wantID)
		})
	}
}

// TestRelaySink_ProducerSpanParent pins the parent rule: the span is parented
// on the remote context stored in the row's headers at encode time (the
// request that wrote the row), and is a root span when no trace context was
// stored. The written message keeps the stored headers verbatim — the relay
// never re-injects its own span, so the consumer still parents on the request.
func TestRelaySink_ProducerSpanParent(t *testing.T) {
	traceID, err := trace.TraceIDFromHex("4bf92f3577b34da6a3ce929d0e0e4736")
	if err != nil {
		t.Fatalf("TraceIDFromHex: %v", err)
	}
	spanID, err := trace.SpanIDFromHex("00f067aa0ba902b7")
	if err != nil {
		t.Fatalf("SpanIDFromHex: %v", err)
	}
	stored := []kafkago.Header{
		cloudevents.ContentTypeHeader(),
		{Key: "traceparent", Value: []byte("00-" + traceID.String() + "-" + spanID.String() + "-01")},
		{Key: "tracestate", Value: []byte("vendor=abc")},
		{Key: "baggage", Value: []byte("order.id=ord-1")},
	}

	cases := []struct {
		name    string
		headers []kafkago.Header
	}{
		{name: "stored trace context", headers: stored},
		{name: "no trace headers", headers: []kafkago.Header{cloudevents.ContentTypeHeader()}},
		{name: "no headers at all", headers: nil},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			relayTracing(t, tracetest.NewSpanRecorder())
			enc := relayEncoded(t, Topic, cloudevents.StreamEvents, "7f1c2d3e-0000-4000-8000-000000000002", tc.headers...)

			writer := &relayFakeWriter{}
			parent := relaySend(t, enc, writer).Parent()
			assertHeadersVerbatim(t, writer.messages[0].Headers, enc.Headers)

			if len(tc.headers) == len(stored) {
				assertRemoteParent(t, parent, traceID, spanID)
				return
			}
			if parent.IsValid() {
				t.Errorf("span parent = %v, want a root span (no trace context stored)", parent)
			}
		})
	}
}

// TestRelaySink_ProducerSpanRecordsError pins that a failed broker write is
// recorded on the span, as the direct publishers do.
func TestRelaySink_ProducerSpanRecordsError(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	relayTracing(t, rec)
	enc := relayEncoded(t, Topic, cloudevents.StreamEvents, "7f1c2d3e-0000-4000-8000-000000000003")
	sink := &RelaySink{writer: &relayFakeWriter{err: errors.New("broker down")}}

	if err := sink.Send(context.Background(), enc); err == nil {
		t.Fatal("Send returned nil, want the broker error")
	}
	ended := rec.Ended()
	if len(ended) != 1 {
		t.Fatalf("recorded %d spans, want 1", len(ended))
	}
	if got := ended[0].Status().Code; got != codes.Error {
		t.Errorf("span status = %v, want Error", got)
	}
	if len(ended[0].Events()) == 0 {
		t.Error("span recorded no exception event for the write error")
	}
}
