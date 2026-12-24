package kafka

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	kafkago "github.com/segmentio/kafka-go"

	"github.com/claudioed/order-management/internal/adapters/kafka/cloudevents"
	"github.com/claudioed/order-management/internal/domain/order"
)

// The consumers below drive REAL use cases over the in-memory stores the
// unit tests already use (never-failing fakes, a DLQ that accepts every
// poison message, a reader whose commit always succeeds). With them every
// outcome of handleMessage is a deterministic one (not a CloudEvent, unknown
// type, malformed payload, rejected command) and the consumer contract is that
// those are dead-lettered or skipped and returned as nil: a non-nil error makes
// Run retry the same message forever, a panic kills the process.

// fuzzedConsumerTypes are the CloudEvents types the consumers dispatch on plus
// one they must ignore. The fuzzer picks one by index so a mutated payload
// reaches every decode path, not just the "unknown type" early return.
var fuzzedConsumerTypes = []string{
	ceTypeCapacityPlanCreated,
	ceTypeCapacityPlanPublished,
	ceTypeCapacityShortageDetected,
	ceTypeBottleneckDetected,
	ceTypeCapacityPlanSuperseded,
	ceTypeWorkUnitCreated,
	ceTypeShipmentConfirmed,
	ceTypePackageMissedLoad,
	ceTypeProductClassified,
	ceTypeTaskCPTMissed,
	ceTypePackageManifested,
	"com.warehouse.wms.somebody.else.Unrelated",
}

// repromiseFuzzCutoff / repromiseFuzzPolicy: a seeded released order whose promise a
// 6h lead-time policy genuinely moves, so a valid event reaches the publish path.
var repromiseFuzzCutoff = time.Date(2026, 9, 15, 9, 0, 0, 0, time.UTC)

func repromiseFuzzPolicy() order.PromisePolicy {
	return order.PromisePolicy{Fallback: order.NewLeadTimePolicy(6*time.Hour, nil)}
}

type fuzzedConsumer struct {
	name   string
	handle func(context.Context, kafkago.Message) error
}

// freshFuzzedConsumers builds one consumer of each kind over fresh stores, so an
// iteration never depends on what an earlier one claimed.
func freshFuzzedConsumers(t *testing.T) []fuzzedConsumer {
	t.Helper()
	return []fuzzedConsumer{
		{"planned-capacity", newKPCFixture().consumer.handleMessage},
		{"release-confirmation", newKRCFixture(t).consumer.handleMessage},
		{"outbound-shipping", newKOSFixture(t).consumer.handleMessage},
		{"product-classification", newClsFixture().consumer.handleMessage},
	}
}

// fuzzCloudEvent wraps data (any bytes) in a well-formed CloudEvents 1.0
// envelope. Valid JSON is embedded as the data object, anything else as a string.
func fuzzCloudEvent(id, typ, subject string, data []byte) []byte {
	env := map[string]any{
		"specversion": "1.0", "id": id, "source": "/fuzz", "type": typ,
		"time": "2026-10-08T14:00:00Z", "datacontenttype": "application/json",
	}
	if subject != "" {
		env["subject"] = subject
	}
	if json.Valid(data) {
		env["data"] = json.RawMessage(data)
	} else {
		env["data"] = string(data)
	}
	b, err := json.Marshal(env)
	if err != nil {
		return nil
	}
	return b
}

// FuzzConsumersHandleEventData: a well-formed CloudEvent envelope around ANY
// data payload and subject never panics a consumer and never makes it return an
// error. Deterministic failures are dead-lettered (or skipped) and committed.
func FuzzConsumersHandleEventData(f *testing.F) {
	f.Add(uint8(0), "ev-1", "plan-1", []byte(`{"plan_id":"plan-1","warehouse_id":"WH-1","location":"SIM1","path_id":"p","window_start":"2026-10-05T08:00:00Z","window_end":"2026-10-05T16:00:00Z","assigned_demand":10,"capacity_over_window":8,"shortage":2}`))
	f.Add(uint8(4), "ev-2", "plan-1", []byte(`{"plan_id":"other"}`))
	f.Add(uint8(5), "ev-3", "ord-1-line-2", []byte(`{"reference":"ord-1","line_no":2}`))
	f.Add(uint8(5), "ev-4", "", []byte(`{"line_no":"x"}`))
	f.Add(uint8(6), "ev-5", "load-1", []byte(`{"load_id":"load-1","orders":[{"order_id":"ord-1"},{"order_id":""}],"version":3}`))
	f.Add(uint8(7), "ev-6", "pkg-1", []byte(`{"source_order_id":"ord-1","cutoff":"not-a-time"}`))
	f.Add(uint8(8), "ev-7", "SKU-1", []byte(`{"sku":"SKU-1","version":-1,"handling_tags":null}`))
	f.Add(uint8(8), "ev-8", "SKU-2", []byte(`[]`))
	f.Add(uint8(0), "", "", []byte(`null`))
	f.Fuzz(func(t *testing.T, typeIdx uint8, id, subject string, data []byte) {
		typ := fuzzedConsumerTypes[int(typeIdx)%len(fuzzedConsumerTypes)]
		raw := fuzzCloudEvent(id, typ, subject, data)
		if raw == nil {
			t.Skip()
		}
		for _, c := range freshFuzzedConsumers(t) {
			if err := c.handle(context.Background(), kafkago.Message{Value: raw}); err != nil {
				t.Fatalf("%s consumer returned %v for a never-failing use case (type %s, subject %q, data %q)", c.name, err, typ, subject, data)
			}
		}
	})
}

// FuzzConsumersHandleRawMessage: any bytes at all on the topic never panic a
// consumer and never make it return an error (a non-CloudEvent is dead-lettered
// or skipped, then committed).
func FuzzConsumersHandleRawMessage(f *testing.F) {
	f.Add([]byte(`{}`))
	f.Add([]byte(`not json`))
	f.Add([]byte(`{"specversion":"1.0","id":"1","source":"/s","type":"` + ceTypeWorkUnitCreated + `"}`))
	f.Add([]byte(`{"event_id":"1","event_type":"x","occurred_at":"2026-09-01T00:00:00Z","source":"legacy","data":{}}`))
	f.Add([]byte{0x00, 0xff, '{'})
	f.Add([]byte(nil))
	f.Fuzz(func(t *testing.T, raw []byte) {
		for _, c := range freshFuzzedConsumers(t) {
			if err := c.handle(context.Background(), kafkago.Message{Value: raw}); err != nil {
				t.Fatalf("%s consumer returned %v for raw %q", c.name, err, raw)
			}
		}
	})
}

// FuzzRepromiseConsumerEventData: the fulfillment consumer (TaskCPTMissed /
// PackageManifested -> RepromiseOrder over a real seeded order) never panics and
// returns nil for a valid envelope around any data. Data that does not decode
// into the consumer's payload struct is skipped by the harness: handleWithRetry
// retries that deterministic decode error maxHandlerAttempts times with real
// backoff before dead-lettering (recorded as an Observation in PBT.md), which
// would make the fuzz loop sleep.
func FuzzRepromiseConsumerEventData(f *testing.F) {
	f.Add(true, "ev-1", []byte(`{"task_id":"t","order_ref":"ord-1-line-1","task_type":"PICK"}`))
	f.Add(false, "ev-2", []byte(`{"package_id":"p","order_ref":"ord-1-line-1"}`))
	f.Add(true, "ev-3", []byte(`{"order_ref":"ord-1-line-"}`))
	f.Add(false, "ev-4", []byte(`{"order_ref":"-line-1"}`))
	f.Add(true, "", []byte(`{}`))
	f.Fuzz(func(t *testing.T, cptMissed bool, id string, data []byte) {
		typ := ceTypePackageManifested
		if cptMissed {
			typ = ceTypeTaskCPTMissed
		}
		raw := fuzzCloudEvent(id, typ, "", data)
		if raw == nil {
			t.Skip()
		}
		e, err := cloudevents.Decode(raw)
		if err != nil {
			t.Skip()
		}
		var decodeErr error
		if cptMissed {
			decodeErr = e.DataAs(&taskCPTMissedData{})
		} else {
			decodeErr = e.DataAs(&packageManifestedData{})
		}
		if decodeErr != nil {
			t.Skip()
		}
		rf := newRepromiseFixture(repromiseFuzzPolicy())
		rf.seedOrder(t, "ord-1", repromiseFuzzCutoff)
		rf.consumer.reader = &scriptedReader{}
		// The documented contract of handleFulfillmentEvent: past a decodable payload the only
		// error is a genuine RepromiseOrder.Execute failure; an unparseable order_ref, an unknown
		// order or a promise that does not move are fail-soft nils. Anything else would be retried
		// (with backoff) and dead-lettered by handleMessage, which still returns nil.
		if err := rf.consumer.handleFulfillmentEvent(context.Background(), e); err != nil {
			t.Fatalf("handleFulfillmentEvent returned %v for a decodable %s (data %q)", err, typ, data)
		}
		rf = newRepromiseFixture(repromiseFuzzPolicy()) // fresh idempotency gate for the full message path
		rf.seedOrder(t, "ord-1", repromiseFuzzCutoff)
		rf.consumer.reader = &scriptedReader{}
		if err := rf.consumer.handleMessage(context.Background(), kafkago.Message{Value: raw}); err != nil {
			t.Fatalf("repromise consumer returned %v (type %s, data %q)", err, typ, data)
		}
	})
}

// FuzzRepromiseConsumerRawMessage: any bytes never panic the fulfillment
// consumer and never make it return an error.
func FuzzRepromiseConsumerRawMessage(f *testing.F) {
	f.Add([]byte(`{}`))
	f.Add([]byte(`garbage`))
	f.Add([]byte{0xff, 0x00})
	f.Fuzz(func(t *testing.T, raw []byte) {
		rf := newRepromiseFixture(repromiseFuzzPolicy())
		rf.consumer.reader = &scriptedReader{}
		if e, err := cloudevents.Decode(raw); err == nil && (e.Type() == ceTypeTaskCPTMissed || e.Type() == ceTypePackageManifested) {
			t.Skip() // a well-formed fulfillment event is FuzzRepromiseConsumerEventData's job
		}
		if err := rf.consumer.handleMessage(context.Background(), kafkago.Message{Value: raw}); err != nil {
			t.Fatalf("repromise consumer returned %v for raw %q", err, raw)
		}
	})
}
