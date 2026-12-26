package inventorystorage_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/claudioed/order-management/internal/adapters/outbound/inventorystorage"
)

// The default HTTP client records a client span and propagates it, so
// inventory-storage's server span joins this trace.
func TestNewClient_DefaultTransportIsTraced(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	previous, prop := otel.GetTracerProvider(), otel.GetTextMapPropagator()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() { otel.SetTracerProvider(previous); otel.SetTextMapPropagator(prop) })

	var traceparent string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		traceparent = r.Header.Get("traceparent")
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(srv.Close)

	ctx, parent := otel.Tracer("test").Start(context.Background(), "parent")
	if err := inventorystorage.NewClient(srv.URL, nil).RevokeReservation(ctx, "res-1"); err != nil {
		t.Fatalf("RevokeReservation: %v", err)
	}
	parent.End()

	var client sdktrace.ReadOnlySpan
	for _, s := range rec.Ended() {
		if s.SpanKind() == trace.SpanKindClient {
			client = s
		}
	}
	if client == nil {
		t.Fatal("no client span recorded")
	}
	if client.Parent().SpanID() != parent.SpanContext().SpanID() {
		t.Error("client span is not a child of the caller's span")
	}
	if !strings.Contains(traceparent, client.SpanContext().SpanID().String()) {
		t.Errorf("traceparent = %q, want the client span's id", traceparent)
	}
}
