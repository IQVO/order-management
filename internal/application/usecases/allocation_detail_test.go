package usecases_test

import (
	"context"
	"reflect"
	"testing"

	"github.com/claudioed/order-management/internal/application/ports"
	"github.com/claudioed/order-management/internal/application/usecases"
	"github.com/claudioed/order-management/internal/domain/shared"
)

// ADR 0058: with AllocationDetail on, the allocations inventory-storage
// returned (bin, container) ride on OrderAllocated lines; off (default) keeps
// today's behaviour: nothing is stored and nothing is published.

var toteAllocation = []shared.LineAllocation{{BinID: "AS-01", ContainerID: "TOTE-000123", Quantity: 2}}

func detailFixture() *fixture {
	f := newFixture()
	f.inventory.allocationsBySKU = map[shared.SKU][]shared.LineAllocation{"SKU-1": toteAllocation}
	return f
}

func TestAllocationDetailOn_OrderAllocatedLinesCarryAllocations(t *testing.T) {
	f := detailFixture()
	uc := f.receiveOrder()
	uc.AllocationDetail = true
	o, err := uc.Execute(context.Background(), []usecases.NewLine{line("SKU-1", 2, "pick"), line("SKU-2", 1, "pick")}, false)
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	ev := findOrderAllocated(t, f.events)
	if len(ev.Lines) != 2 {
		t.Fatalf("released lines = %d, want 2", len(ev.Lines))
	}
	if got := ev.Lines[0].Allocations; !reflect.DeepEqual(got, toteAllocation) {
		t.Errorf("line 1 allocations = %+v, want %+v", got, toteAllocation)
	}
	if got := ev.Lines[1].Allocations; len(got) != 0 {
		t.Errorf("line 2 (no allocations from inventory) = %+v, want none", got)
	}
	if got := o.Lines()[0].Allocations(); !reflect.DeepEqual(got, toteAllocation) {
		t.Errorf("stored allocations = %+v, want %+v", got, toteAllocation)
	}
}

func TestAllocationDetailOff_LegacyUnchanged(t *testing.T) {
	f := detailFixture()
	o, err := f.receiveOrder().Execute(context.Background(), []usecases.NewLine{line("SKU-1", 2, "pick")}, false)
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	ev := findOrderAllocated(t, f.events)
	if got := ev.Lines[0].Allocations; got != nil {
		t.Errorf("allocations on the event = %+v, want nil when the mode is off", got)
	}
	if got := o.Lines()[0].Allocations(); got != nil {
		t.Errorf("stored allocations = %+v, want nil when the mode is off", got)
	}
}

func TestAllocationDetailOn_RetryAllocationCarriesAllocations(t *testing.T) {
	f := detailFixture()
	f.inventory.reserveErrBySKU["SKU-1"] = ports.ErrInsufficientStock
	rec := f.receiveOrder()
	rec.AllocationDetail = true
	o, err := rec.Execute(context.Background(), []usecases.NewLine{line("SKU-1", 2, "pick")}, true)
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	f.events.reset()
	delete(f.inventory.reserveErrBySKU, "SKU-1")
	retry := f.retryAllocation()
	retry.AllocationDetail = true
	if _, err := retry.Execute(context.Background(), o.ID()); err != nil {
		t.Fatalf("retry: %v", err)
	}
	ev := findOrderAllocated(t, f.events)
	if got := ev.Lines[0].Allocations; !reflect.DeepEqual(got, toteAllocation) {
		t.Errorf("retry allocations = %+v, want %+v", got, toteAllocation)
	}
}
