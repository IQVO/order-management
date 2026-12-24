package kafka

import (
	"go.opentelemetry.io/otel/attribute"
	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"
	"go.opentelemetry.io/otel/trace"
)

// producerSpanOptions returns the start options of every `kafka.publish`
// producer span this package emits — Publisher.Publish, AnalyticsPublisher's
// write and the outbox relay's RelaySink.Send — so the three paths cannot
// drift apart on kind or attributes: a backend sees the same span shape for
// a topic whichever path produced the message (ADR 0057).
//
// messageID is the CloudEvents `id` (`messaging.message.id`); empty omits
// the attribute, which is exactly what the analytics publisher has always
// done. The order matches the direct publishers' pre-existing one.
func producerSpanOptions(topic, eventType, messageID string) []trace.SpanStartOption {
	attrs := []attribute.KeyValue{
		semconv.MessagingSystemKafka,
		semconv.MessagingDestinationName(topic),
		semconv.MessagingOperationName("publish"),
	}
	if messageID != "" {
		attrs = append(attrs, semconv.MessagingMessageID(messageID))
	}
	attrs = append(attrs, semconv.CloudEventsEventType(eventType))
	return []trace.SpanStartOption{
		trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(attrs...),
	}
}
