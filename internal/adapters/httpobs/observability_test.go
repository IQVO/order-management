package httpobs

import (
	"bytes"
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/go-chi/chi/v5"
	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

func TestUseObservability_ExcludesProbesEverywhere(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	reader := sdkmetric.NewManualReader()
	previousTP, previousMP := otel.GetTracerProvider(), otel.GetMeterProvider()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	t.Cleanup(func() { otel.SetTracerProvider(previousTP); otel.SetMeterProvider(previousMP) })

	var logs bytes.Buffer
	r := chi.NewRouter()
	UseObservability(r, r, "svc", slog.New(slog.NewJSONHandler(&logs, nil)))
	ok := func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }
	r.Get(healthzPath, ok)
	r.Get(readyzPath, ok)
	r.Get("/things", ok)

	get := func(path string) {
		r.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, path, nil))
	}
	get(healthzPath)
	get(readyzPath)
	if got := len(rec.Ended()); got != 0 {
		t.Fatalf("probes recorded %d spans, want 0", got)
	}
	if logs.Len() != 0 {
		t.Fatalf("probes were logged: %s", logs.String())
	}
	if n := durationCount(t, reader); n != 0 {
		t.Fatalf("probes recorded %d durations, want 0", n)
	}

	get("/things")
	if got := len(rec.Ended()); got != 1 {
		t.Fatalf("spans = %d, want 1", got)
	}
	if !strings.Contains(logs.String(), `"route":"/things"`) || !strings.Contains(logs.String(), `"request_id":`) {
		t.Fatalf("request log missing: %s", logs.String())
	}
	if n := durationCount(t, reader); n != 1 {
		t.Fatalf("durations = %d, want 1", n)
	}
}

// durationCount sums the request-duration histogram's observations.
func durationCount(t *testing.T, reader sdkmetric.Reader) uint64 {
	t.Helper()
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatalf("collect: %v", err)
	}
	var n uint64
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if h, ok := m.Data.(metricdata.Histogram[float64]); ok && m.Name == "http.server.request.duration" {
				for _, p := range h.DataPoints {
					n += p.Count
				}
			}
		}
	}
	return n
}
