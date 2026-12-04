package kafka_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/claudioed/order-management/internal/adapters/outbound/kafka"
	"github.com/claudioed/order-management/internal/domain/shared"
)

// ADR 0058: lines[].allocations is an OPTIONAL additive member: omitted when
// empty (bytes identical to the pre-0058 payload, pinned by
// emptySiteAllocatedData), present as [{bin_id, container_id?, quantity}].

func TestAllocationDetail_GoldenPayloadBytes(t *testing.T) {
	promise := time.Date(2026, 11, 6, 18, 0, 0, 0, time.UTC)
	lines := []shared.ReleasedLine{
		{LineNo: 1, SKU: "SKU-1", PathID: "pick", GiftWrap: true, FulfillmentClass: "SINGLE", Allocations: []shared.LineAllocation{
			{BinID: "AS-01", ContainerID: "TOTE-000123", Quantity: 2},
			{BinID: "A-1-1", Quantity: 1},
		}},
	}
	const want = `{"order_id":"ord-1","promise_date":"2026-11-06T18:00:00Z","lines":[{"line_no":1,"sku":"SKU-1","path_id":"pick","gift_wrap":true,"fulfillment_class":"SINGLE","allocations":[{"bin_id":"AS-01","container_id":"TOTE-000123","quantity":2},{"bin_id":"A-1-1","quantity":1}]}]}`

	enc, ok, err := kafka.NewPublisher(&fakeWriter{}).Encode(context.Background(), shared.NewOrderAllocatedWithPromise(siteGoldenTime, "ord-1", promise, "", "", lines))
	if err != nil || !ok {
		t.Fatalf("Encode: ok=%v err=%v", ok, err)
	}
	var env struct {
		Data json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(enc.Value, &env); err != nil {
		t.Fatal(err)
	}
	if string(env.Data) != want {
		t.Errorf("data bytes:\n got: %s\nwant: %s", env.Data, want)
	}
}

func TestAllocationDetail_EmptyAllocationsAreByteIdenticalToLegacy(t *testing.T) {
	promise := time.Date(2026, 11, 6, 18, 0, 0, 0, time.UTC)
	ev := shared.NewOrderAllocatedWithPromise(siteGoldenTime, "ord-1", promise, "", "", []shared.ReleasedLine{
		{LineNo: 1, SKU: "SKU-1", PathID: "pick", GiftWrap: true, FulfillmentClass: "SINGLE", Allocations: []shared.LineAllocation{}},
	})
	enc, _, err := kafka.NewPublisher(&fakeWriter{}).Encode(context.Background(), ev)
	if err != nil {
		t.Fatal(err)
	}
	var env struct {
		Data json.RawMessage `json:"data"`
	}
	_ = json.Unmarshal(enc.Value, &env)
	if string(env.Data) != emptySiteAllocatedData {
		t.Errorf("data bytes:\n got: %s\nwant: %s", env.Data, emptySiteAllocatedData)
	}
}
