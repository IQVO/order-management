package memory_test

import (
	"context"
	"reflect"
	"testing"

	"github.com/claudioed/order-management/internal/adapters/outbound/memory"
	"github.com/claudioed/order-management/internal/domain/order"
	"github.com/claudioed/order-management/internal/domain/shared"
)

func TestOrderRepo_RoundTripsLineAllocations(t *testing.T) {
	repo := memory.NewOrderRepo()
	l, _ := order.NewOrderLine(1, "SKU-1", 2, shared.DefaultPathId, false)
	o, _ := order.New("ord-alloc", []*order.OrderLine{l}, true)
	_ = o.Allocate(1, "res-1")
	want := []shared.LineAllocation{{BinID: "AS-01", ContainerID: "TOTE-1", Quantity: 2}}
	if err := o.RecordAllocations(1, want); err != nil {
		t.Fatal(err)
	}
	if err := repo.Save(context.Background(), o); err != nil {
		t.Fatal(err)
	}
	got, err := repo.FindByID(context.Background(), "ord-alloc")
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got.Lines()[0].Allocations(), want) {
		t.Fatalf("Allocations = %+v, want %+v", got.Lines()[0].Allocations(), want)
	}
}
