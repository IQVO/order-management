package inventorystorage_test

import (
	"context"
	"net/http"
	"reflect"
	"testing"

	"github.com/claudioed/order-management/internal/adapters/outbound/inventorystorage"
	"github.com/claudioed/order-management/internal/application/ports"
	"github.com/claudioed/order-management/internal/domain/shared"
)

// ADR 0058: the client decodes the reservation's allocations (binId,
// containerId, quantity) from inventory-storage's published Reservation.

func TestReserveDecodesAllocationsBinAndContainer(t *testing.T) {
	var got captured
	body := `{"id":"res-7","sku":"SKU-1","quantity":5,"demandRef":"ord-7","status":"ACTIVE","allocations":[` +
		`{"stockUnitId":"su-1","binId":"AS-01","quantity":3,"containerId":"TOTE-000123"},` +
		`{"stockUnitId":"su-2","binId":"A-1-1","quantity":2}]}`
	srv := newServer(t, http.StatusCreated, body, &got)

	res, err := inventorystorage.NewClient(srv.URL, nil).Reserve(context.Background(), ports.ReservationRequest{SKU: "SKU-1", Quantity: 5, DemandRef: "ord-7", LineNo: 1})
	if err != nil {
		t.Fatalf("Reserve: %v", err)
	}
	want := []shared.LineAllocation{
		{BinID: "AS-01", ContainerID: "TOTE-000123", Quantity: 3},
		{BinID: "A-1-1", Quantity: 2},
	}
	if !reflect.DeepEqual(res.Allocations, want) {
		t.Fatalf("Allocations = %+v, want %+v", res.Allocations, want)
	}
	if res.ReservationID != "res-7" {
		t.Fatalf("ReservationID = %q", res.ReservationID)
	}
}

func TestReserveWithoutAllocationsLeavesThemEmpty(t *testing.T) {
	var got captured
	srv := newServer(t, http.StatusCreated, `{"id":"res-8"}`, &got)
	res, err := inventorystorage.NewClient(srv.URL, nil).Reserve(context.Background(), ports.ReservationRequest{SKU: "SKU-1", Quantity: 1})
	if err != nil {
		t.Fatalf("Reserve: %v", err)
	}
	if len(res.Allocations) != 0 {
		t.Fatalf("Allocations = %+v, want none", res.Allocations)
	}
}
