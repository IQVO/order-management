package inventorystorage_test

import (
	"context"
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"

	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/claudioed/order-management/internal/adapters/outbound/inventorystorage"
	"github.com/claudioed/order-management/internal/application/errdesc"
)

// Credentials in the configured base URL reach neither the client span nor the
// telemetry text of the transport error.
func TestClient_TransportErrorTelemetryCarriesNoCredentials(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	t.Cleanup(func() { otel.SetTracerProvider(noop.NewTracerProvider()) })

	srv := httptest.NewServer(nil)
	base := strings.Replace(srv.URL, "://", "://s3cretuser:s3cretpass@", 1)
	srv.Close() // every call now fails in the transport

	err := inventorystorage.NewClient(base, nil).RevokeReservation(context.Background(), "res-1")
	if err == nil {
		t.Fatal("want a transport error")
	}
	telemetry := errdesc.Safe(err)
	for _, s := range rec.Ended() {
		telemetry += fmt.Sprint(" ", s.Status().Description, s.Attributes(), s.Events())
	}
	if len(rec.Ended()) == 0 || strings.Contains(telemetry, "s3cret") {
		t.Errorf("telemetry = %s", telemetry)
	}
}
