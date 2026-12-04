//go:build integration

package postgres_test

import (
	"context"
	"reflect"
	"testing"

	"github.com/claudioed/order-management/internal/adapters/outbound/postgres"
	"github.com/claudioed/order-management/internal/domain/shared"
)

// ADR 0058: order_lines.allocations (JSONB NULL) round-trips the line's
// allocations; a line without any reads back nil.
func TestOrderRepo_RoundTripsLineAllocations(t *testing.T) {
	pool := versionDB(t)
	repo := postgres.NewOrderRepo(pool)
	ctx := context.Background()
	id := shared.OrderId("ord-alloc-roundtrip")
	o := mustSingleLineOrder(t, id)
	if err := o.Allocate(1, "res-1"); err != nil {
		t.Fatal(err)
	}
	if err := repo.Save(ctx, o); err != nil {
		t.Fatalf("Save (no allocations): %v", err)
	}
	got, err := repo.FindByID(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if a := got.Lines()[0].Allocations(); a != nil {
		t.Fatalf("Allocations without any = %+v, want nil", a)
	}

	want := []shared.LineAllocation{{BinID: "AS-01", ContainerID: "TOTE-1", Quantity: 1}, {BinID: "A-1-1", Quantity: 1}}
	if err := got.RecordAllocations(1, want); err != nil {
		t.Fatal(err)
	}
	if err := repo.Save(ctx, got); err != nil {
		t.Fatalf("Save: %v", err)
	}
	again, err := repo.FindByID(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(again.Lines()[0].Allocations(), want) {
		t.Fatalf("Allocations = %+v, want %+v", again.Lines()[0].Allocations(), want)
	}

	if err := again.LoseReservation(1); err != nil {
		t.Fatal(err)
	}
	if err := repo.Save(ctx, again); err != nil {
		t.Fatal(err)
	}
	cleared, _ := repo.FindByID(ctx, id)
	if a := cleared.Lines()[0].Allocations(); a != nil {
		t.Fatalf("Allocations after LoseReservation = %+v, want nil", a)
	}
}
