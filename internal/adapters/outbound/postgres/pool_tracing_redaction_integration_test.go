//go:build integration

package postgres_test

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/claudioed/order-management/internal/adapters/outbound/postgres"
)

// A failed query is visible by SQLSTATE, without the value Postgres quotes.
func TestNewPool_QueryErrorSpansCarryNoValues(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	t.Cleanup(func() { otel.SetTracerProvider(noop.NewTracerProvider()) })

	ctx, parent := otel.Tracer("test").Start(context.Background(), "parent")
	defer parent.End()
	pool, err := postgres.NewPool(ctx, sharedURL)
	if err != nil {
		t.Fatalf("NewPool: %v", err)
	}
	t.Cleanup(pool.Close)

	var got int
	err = pool.QueryRow(ctx, "SELECT CAST($1::text AS int)", "s3cret").Scan(&got)
	if err == nil || !strings.Contains(err.Error(), "s3cret") {
		t.Fatalf("the cast must fail quoting the value, got %v", err)
	}

	var dump string
	for _, s := range rec.Ended() {
		dump += fmt.Sprint(" ", s.Status().Description, s.Attributes(), s.Events())
	}
	if strings.Contains(dump, "s3cret") {
		t.Errorf("span carries the value: %s", dump)
	}
	if !strings.Contains(dump, "22P02") {
		t.Errorf("span lost the SQLSTATE: %s", dump)
	}
}
