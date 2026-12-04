package order_test

import (
	"errors"
	"reflect"
	"testing"

	"github.com/claudioed/order-management/internal/domain/order"
	"github.com/claudioed/order-management/internal/domain/shared"
)

func allocatedOrder(t *testing.T) *order.Order {
	t.Helper()
	l, err := order.NewOrderLine(1, "SKU-1", 2, shared.DefaultPathId, false)
	if err != nil {
		t.Fatal(err)
	}
	o, err := order.New("ord-1", []*order.OrderLine{l}, true)
	if err != nil {
		t.Fatal(err)
	}
	if err := o.Allocate(1, "res-1"); err != nil {
		t.Fatal(err)
	}
	return o
}

func TestRecordAllocations_StoresACopyOnAnAllocatedLine(t *testing.T) {
	o := allocatedOrder(t)
	in := []shared.LineAllocation{{BinID: "AS-01", ContainerID: "TOTE-1", Quantity: 2}}
	if err := o.RecordAllocations(1, in); err != nil {
		t.Fatalf("RecordAllocations: %v", err)
	}
	in[0].BinID = "mutated"
	got := o.Lines()[0].Allocations()
	if want := []shared.LineAllocation{{BinID: "AS-01", ContainerID: "TOTE-1", Quantity: 2}}; !reflect.DeepEqual(got, want) {
		t.Fatalf("Allocations = %+v, want %+v", got, want)
	}
	got[0].BinID = "mutated-too"
	if o.Lines()[0].Allocations()[0].BinID != "AS-01" {
		t.Fatal("Allocations() must return a copy")
	}
}

func TestRecordAllocations_RefusesANonAllocatedLine(t *testing.T) {
	l, _ := order.NewOrderLine(1, "SKU-1", 1, shared.DefaultPathId, false)
	o, _ := order.New("ord-2", []*order.OrderLine{l}, true)
	if err := o.RecordAllocations(1, []shared.LineAllocation{{BinID: "B", Quantity: 1}}); !errors.Is(err, order.ErrLineNotAllocated) {
		t.Fatalf("err = %v, want ErrLineNotAllocated", err)
	}
	if err := o.RecordAllocations(9, nil); err == nil {
		t.Fatal("unknown line must fail")
	}
}

func TestLoseReservation_ClearsAllocations(t *testing.T) {
	o := allocatedOrder(t)
	_ = o.RecordAllocations(1, []shared.LineAllocation{{BinID: "AS-01", Quantity: 2}})
	if err := o.LoseReservation(1); err != nil {
		t.Fatal(err)
	}
	if got := o.Lines()[0].Allocations(); got != nil {
		t.Fatalf("Allocations after LoseReservation = %+v, want nil", got)
	}
}

func TestRestoreAllocations_RehydratesALine(t *testing.T) {
	id := "res-1"
	l := order.RehydrateOrderLine(1, "SKU-1", 2, shared.DefaultPathId, false, order.LineAllocated, &id)
	l.RestoreAllocations([]shared.LineAllocation{{BinID: "B", ContainerID: "C", Quantity: 2}})
	if got := l.Allocations(); len(got) != 1 || got[0].ContainerID != "C" {
		t.Fatalf("Allocations = %+v", got)
	}
}
