package kafka_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	kafkago "github.com/segmentio/kafka-go"

	inboundkafka "github.com/claudioed/order-management/internal/adapters/inbound/kafka"
	"github.com/claudioed/order-management/internal/adapters/kafka/cloudevents"
)

var analyticsFuzzTypes = []string{
	"OrderReceived", "OrderAllocated", "OrderPartiallyAllocated", "OrderAllocationPartiallyFailed",
	"OrderReleased", "OrderCancelled", "OrderLineAllocated", "OrderLineBackordered", "OrderLineReleased",
	"OrderRepromised", "SomethingElse",
}

func analyticsFuzzEnvelope(id, name string, data []byte) []byte {
	env := map[string]any{
		"specversion": "1.0", "id": id, "source": "/fuzz", "type": omTypePrefix + name,
		"time": "2026-10-08T14:00:00Z", "datacontenttype": "application/json",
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

// analyticsPoison reports whether err is one of the deterministic outcomes Run logs
// and moves past (never retries): a non-CloudEvent, or a payload whose data does not
// decode into the projection's union struct (Observation in PBT.md: the event id is
// already marked processed when that happens).
func analyticsPoison(err error) bool {
	return errors.Is(err, cloudevents.ErrNotCloudEvent) || strings.HasPrefix(err.Error(), "analytics: decode data:")
}

// FuzzAnalyticsConsumerEventData: a well-formed CloudEvent envelope around ANY data
// payload never panics the projector; the only errors allowed are the classified
// deterministic ones (which Run logs and skips), never a store failure.
func FuzzAnalyticsConsumerEventData(f *testing.F) {
	f.Add(uint8(0), "ev-1", []byte(`{"order_id":"o1","path_id":"p"}`))
	f.Add(uint8(1), "ev-2", []byte(`{"path_id":"p","promise_basis":"LeadTime","promise_cutoff_at":"2026-10-08T14:00:00Z","split_shipment":true}`))
	f.Add(uint8(1), "ev-3", []byte(`{"promise_cutoff_at":"nope"}`))
	f.Add(uint8(2), "ev-4", []byte(`{"line_no":"x"}`))
	f.Add(uint8(6), "ev-5", []byte(`{"line_no":-1,"path_id":"p"}`))
	f.Add(uint8(9), "", []byte(`null`))
	f.Fuzz(func(t *testing.T, typeIdx uint8, id string, data []byte) {
		name := analyticsFuzzTypes[int(typeIdx)%len(analyticsFuzzTypes)]
		raw := analyticsFuzzEnvelope(id, name, data)
		if raw == nil {
			t.Skip()
		}
		c := &inboundkafka.AnalyticsConsumer{Projection: &fakeProjection{}, Processed: newFakeProcessed()}
		if err := c.HandleMessage(context.Background(), raw); err != nil && !analyticsPoison(err) {
			t.Fatalf("HandleMessage returned %v (type %s, data %q)", err, name, data)
		}
		if err := c.Handle(context.Background(), kafkago.Message{Topic: "t", Value: raw}); err != nil && !analyticsPoison(err) {
			t.Fatalf("Handle returned %v (type %s, data %q)", err, name, data)
		}
	})
}

// FuzzAnalyticsConsumerRawMessage: any bytes never panic the projector; a non-CloudEvent
// is reported as cloudevents.ErrNotCloudEvent (Run logs it at WARN and moves on).
func FuzzAnalyticsConsumerRawMessage(f *testing.F) {
	f.Add([]byte(`{}`))
	f.Add([]byte(`not json`))
	f.Add([]byte{0x00, 0xff, '{'})
	f.Add([]byte(`{"event_id":"1","event_type":"OrderReceived","occurred_at":"2026-09-01T00:00:00Z","source":"legacy","data":{}}`))
	f.Fuzz(func(t *testing.T, raw []byte) {
		c := &inboundkafka.AnalyticsConsumer{Projection: &fakeProjection{}, Processed: newFakeProcessed()}
		if err := c.HandleMessage(context.Background(), raw); err != nil && !analyticsPoison(err) {
			t.Fatalf("HandleMessage returned %v for raw %q", err, raw)
		}
	})
}
