package kafka

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"testing"

	kafkago "github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

const testTraceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"

func recordSpans(t *testing.T) *tracetest.SpanRecorder {
	t.Helper()
	rec := tracetest.NewSpanRecorder()
	previous, prop := otel.GetTracerProvider(), otel.GetTextMapPropagator()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() { otel.SetTracerProvider(previous); otel.SetTextMapPropagator(prop) })
	return rec
}

type failingDLQWriter struct{ err error }

func (w failingDLQWriter) WriteMessages(context.Context, ...kafkago.Message) error { return w.err }

func TestWriteDLQ_EmitsOneProducerSpanUnderTheOriginalTrace(t *testing.T) {
	for name, writeErr := range map[string]error{"ok": nil, "failed": errors.New("broker down")} {
		t.Run(name, func(t *testing.T) {
			rec := recordSpans(t)
			headers := []kafkago.Header{
				{Key: "traceparent", Value: []byte(testTraceparent)},
				{Key: dlqHeaderSourceTopic, Value: []byte("src")},
			}
			err := writeDLQ(context.Background(), failingDLQWriter{writeErr}, kafkago.Message{Headers: headers})
			if !errors.Is(err, writeErr) {
				t.Fatalf("writeDLQ = %v, want %v", err, writeErr)
			}
			spans := rec.Ended()
			if len(spans) != 1 {
				t.Fatalf("spans = %d, want 1", len(spans))
			}
			span := spans[0]
			if span.Name() != "kafka.publish src.dlq" || span.SpanKind() != trace.SpanKindProducer {
				t.Errorf("span = %s %v", span.Name(), span.SpanKind())
			}
			if span.Parent().SpanID().String() != "00f067aa0ba902b7" {
				t.Errorf("parent = %s", span.Parent().SpanID())
			}
			if (span.Status().Code == codes.Error) != (writeErr != nil) {
				t.Errorf("status = %v", span.Status())
			}
		})
	}
}

func TestEndConsumeSpan_RecordsFailuresButNotShutdown(t *testing.T) {
	for name, tt := range map[string]struct {
		err  error
		want codes.Code
	}{
		"success":  {nil, codes.Unset},
		"failure":  {errors.New("commit failed"), codes.Error},
		"shutdown": {context.Canceled, codes.Unset},
	} {
		t.Run(name, func(t *testing.T) {
			rec := recordSpans(t)
			_, span := otel.Tracer("test").Start(context.Background(), "consume")
			endConsumeSpan(span, &tt.err)
			if got := rec.Ended()[0].Status().Code; got != tt.want {
				t.Errorf("status = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestAnalyticsConsumer_FailureLogCarriesTheConsumeSpanContext(t *testing.T) {
	recordSpans(t)
	var logs bytes.Buffer
	c := &AnalyticsConsumer{Logger: slog.New(slog.NewJSONHandler(&logs, nil))}
	msg := kafkago.Message{Topic: "a", Value: []byte("not json"), Headers: []kafkago.Header{{Key: "traceparent", Value: []byte(testTraceparent)}}}

	ctx, err := c.consume(context.Background(), msg)
	if err == nil {
		t.Fatal("consume accepted a non-CloudEvent")
	}
	if got := trace.SpanContextFromContext(ctx).TraceID().String(); got != "4bf92f3577b34da6a3ce929d0e0e4736" {
		t.Fatalf("trace id = %s, want the producer's", got)
	}
}
