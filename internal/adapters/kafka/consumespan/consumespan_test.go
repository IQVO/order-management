package consumespan

import (
	"context"
	"errors"
	"testing"

	kafkago "github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

const traceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"

func TestProcess(t *testing.T) {
	boom := errors.New("boom")
	tests := []struct {
		name      string
		live      bool
		err       error
		wantSpans int
	}{
		{"live message gets a span", true, nil, 1},
		{"live failure is recorded", true, boom, 1},
		{"replayed message gets none", false, nil, 0},
		{"replay failure is still recorded", false, boom, 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rec := tracetest.NewSpanRecorder()
			previous, prop := otel.GetTracerProvider(), otel.GetTextMapPropagator()
			otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
			otel.SetTextMapPropagator(propagation.TraceContext{})
			t.Cleanup(func() { otel.SetTracerProvider(previous); otel.SetTextMapPropagator(prop) })

			msg := kafkago.Message{Topic: "t", Headers: []kafkago.Header{{Key: "traceparent", Value: []byte(traceparent)}}}
			ctx, err := Process(context.Background(), "test", msg, tt.live, func(context.Context) error { return tt.err })
			if !errors.Is(err, tt.err) {
				t.Fatalf("err = %v, want %v", err, tt.err)
			}
			spans := rec.Ended()
			if len(spans) != tt.wantSpans {
				t.Fatalf("spans = %d, want %d", len(spans), tt.wantSpans)
			}
			if tt.wantSpans == 0 {
				return
			}
			assertConsumeSpan(t, ctx, spans[0], tt.err != nil)
		})
	}
}

func assertConsumeSpan(t *testing.T, ctx context.Context, span sdktrace.ReadOnlySpan, failed bool) {
	t.Helper()
	if span.Name() != "kafka.consume t" || span.SpanKind() != trace.SpanKindConsumer {
		t.Errorf("span = %s %v", span.Name(), span.SpanKind())
	}
	if span.Parent().SpanID().String() != "00f067aa0ba902b7" {
		t.Errorf("parent = %s, want the producer's span", span.Parent().SpanID())
	}
	if trace.SpanContextFromContext(ctx).SpanID() != span.SpanContext().SpanID() {
		t.Error("returned context does not carry the span, so logs would lose trace_id")
	}
	if (span.Status().Code == codes.Error) != failed {
		t.Errorf("status = %v", span.Status())
	}
}
