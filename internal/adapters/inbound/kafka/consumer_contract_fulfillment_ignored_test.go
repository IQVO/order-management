package kafka

// Messages the pinned fulfillment-execution spec documents on
// warehouse.fulfillment.events that RepromiseConsumer deliberately does NOT
// read. The consumer is a Conformist on a shared fan-out topic: it acts on
// TaskCPTMissed and PackageManifested only (ADR 0018 section 5), and every
// other type is "not ours" — skipped without an error, a retry, a dead
// letter or a repromise.

import (
	"context"
	"testing"

	"github.com/claudioed/order-management/internal/adapters/kafka/cloudevents"
)

// fulfillmentDeliberatelyIgnored names the messages the pinned producer spec
// documents on the shared channel that this consumer reads on purpose as
// "not ours", with the reason.
//
// changed because: the fulfillment-execution pin was refreshed to its develop
// spec, which added TaskLeaseReleased (a leased task went back to the pool
// because the equipment it needs went away). It carries no order reference and
// nothing in order-management's promise or repromise logic acts on it.
var fulfillmentDeliberatelyIgnored = map[string]string{
	"TaskLeaseReleased": "task-level equipment fact without an order_ref; exception-management is its intended reader, not this consumer",
}

// Each message named above is still documented on the subscribed channel (a
// producer that drops it makes this note stale) and is not one of the types
// the handler routes.
func TestDeliberatelyIgnoredMessagesAreOnThePinnedChannel_Fulfillment(t *testing.T) {
	doc := loadPinnedAsyncAPI(t, pinnedFulfillmentSpec)
	onChannel := map[string]bool{}
	for _, name := range doc.channelMessageRefs(t, FulfillmentEventsTopic, "subscribe") {
		onChannel[name] = true
	}
	for name := range fulfillmentDeliberatelyIgnored {
		if !onChannel[name] {
			t.Errorf("%s is named as deliberately ignored but the pinned spec no longer documents it on %s", name, FulfillmentEventsTopic)
			continue
		}
		switch got := doc.documentedType(t, doc.message(t, name)); got {
		case ceTypeTaskCPTMissed, ceTypePackageManifested:
			t.Errorf("%s documents routed type %s; it cannot be deliberately ignored", name, got)
		}
	}
}

// Every example the producer documents for an ignored message decodes
// through the REAL cloudevents.Decode and is skipped by the REAL
// handleFulfillmentEvent: no error, nothing published.
func TestIgnoredFulfillmentMessages_ExamplesAreNotOurs(t *testing.T) {
	for message, reason := range fulfillmentDeliberatelyIgnored {
		for _, ex := range fulfillmentGoldenExamples(t, message) {
			t.Run(message+"/"+ex.Name, func(t *testing.T) {
				evt, err := cloudevents.Decode(goldenJSON(t, ex.Payload))
				if err != nil {
					t.Fatalf("decode %s example (%s): %v", message, reason, err)
				}
				if evt.Type() == ceTypeTaskCPTMissed || evt.Type() == ceTypePackageManifested {
					t.Fatalf("%s example carries routed type %s; it is not an ignored message", message, evt.Type())
				}
				rf := newFulfillmentContractFixture(t)
				if err := rf.consumer.handleFulfillmentEvent(context.Background(), evt); err != nil {
					t.Fatalf("an ignored type must be skipped without an error: %v", err)
				}
				if len(rf.events.published) != 0 {
					t.Errorf("ignored type %s was acted on (%d events published)", evt.Type(), len(rf.events.published))
				}
			})
		}
	}
}
