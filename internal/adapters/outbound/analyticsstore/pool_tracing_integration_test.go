//go:build integration

package analyticsstore_test

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/claudioed/order-management/internal/adapters/outbound/analyticsstore"
)

// The pool traces queries without their bound values and reports its
// statistics.
func TestNewPool_IsInstrumented(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	reader := sdkmetric.NewManualReader()
	previousTP, previousMP := otel.GetTracerProvider(), otel.GetMeterProvider()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	t.Cleanup(func() { otel.SetTracerProvider(previousTP); otel.SetMeterProvider(previousMP) })

	// otelpgx only adds child spans, so the query runs under a parent.
	ctx, parent := otel.Tracer("test").Start(context.Background(), "parent")
	defer parent.End()
	pool, err := analyticsstore.NewPool(ctx, requireAnalyticsURL(t))
	if err != nil {
		t.Fatalf("NewPool: %v", err)
	}
	t.Cleanup(pool.Close)

	const secret = "bound-value-must-not-leak"
	var got string
	if err := pool.QueryRow(ctx, "SELECT $1::text", secret).Scan(&got); err != nil {
		t.Fatalf("query: %v", err)
	}

	var statement bool
	for _, s := range rec.Ended() {
		dump := s.Name() + fmt.Sprint(s.Events())
		for _, kv := range s.Attributes() {
			dump += " " + kv.Value.String()
		}
		statement = statement || strings.Contains(dump, "SELECT $1::text")
		if strings.Contains(dump, secret) {
			t.Errorf("span %q carries the bound value", s.Name())
		}
	}
	if !statement {
		t.Error("no span carries the statement")
	}

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(ctx, &rm); err != nil {
		t.Fatalf("collect: %v", err)
	}
	var names []string
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			names = append(names, m.Name)
		}
	}
	if !strings.Contains(strings.Join(names, " "), "pgxpool.") {
		t.Errorf("no pgxpool.* statistics reported, got %v", names)
	}
}
