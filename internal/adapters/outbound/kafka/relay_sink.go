package kafka

import (
	"context"
	"errors"
	"fmt"

	"github.com/claudioed/order-management/internal/application/errdesc"

	kafkago "github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"

	"github.com/claudioed/order-management/internal/adapters/kafka/cloudevents"
)

// RelaySink is the outbox relay's Sink: it wraps a *kafkago.Writer with NO
// fixed topic (AllowAutoTopicCreation, Hash balancer — same defaults every
// other writer in this package uses, see Publisher.NewWriterForTopic's doc
// comment on why Hash and not LeastBytes) and sets each message's Topic
// from its own Encoded.Topic before writing. kafka-go rejects a message
// that sets Topic when the Writer ALSO has one configured, and vice
// versa — which is exactly why Publisher's and AnalyticsPublisher's own
// writers keep their fixed topic and never set kafkago.Message.Topic
// themselves: only this relay-only writer routes per message.
type RelaySink struct {
	writer Writer
}

// NewRelaySink builds a RelaySink over a fresh writer addressed at
// brokers, with no topic of its own.
func NewRelaySink(brokers ...string) *RelaySink {
	return &RelaySink{writer: &kafkago.Writer{
		BatchTimeout:           syncWriterBatchTimeout,
		RequiredAcks:           syncWriterRequiredAcks,
		Addr:                   kafkago.TCP(brokers...),
		Balancer:               &kafkago.Hash{},
		AllowAutoTopicCreation: true,
	}}
}

// Send writes enc to its own Topic, keyed and headered exactly as it was
// encoded, inside ONE producer span per drained message (ADR 0057): the
// same `kafka.publish <topic>` name, producer kind and messaging
// attributes the direct publisher of that topic emits.
//
// The span's parent is the remote context stored in enc.Headers at encode
// time — the request that wrote the outbox row — restored with the global
// propagator's Extract; a row stored without trace context yields a root
// span. The headers themselves go to the broker verbatim: the relay never
// injects its own span, so a consumer still parents on the original
// request (ADR 0022 §4, ADR 0041), not on a later, unrelated relay pass.
func (s *RelaySink) Send(ctx context.Context, enc Encoded) error {
	headers := enc.Headers // Extract only reads; the copy keeps that a guarantee
	ctx, span := otel.Tracer(tracerName).Start(
		otel.GetTextMapPropagator().Extract(ctx, headerCarrier{headers: &headers}),
		"kafka.publish "+enc.Topic,
		producerSpanOptions(enc.Topic, enc.EventType, relayMessageID(enc))...,
	)
	defer span.End()

	msg := kafkago.Message{Topic: enc.Topic, Key: enc.Key, Value: enc.Value, Headers: enc.Headers}
	if err := s.writer.WriteMessages(ctx, msg); err != nil {
		span.RecordError(errors.New(errdesc.Safe(err)))
		span.SetStatus(codes.Error, errdesc.Safe(err))
		return fmt.Errorf("kafka: relay send %s to %s: %w", enc.EventType, enc.Topic, err)
	}
	return nil
}

// relayMessageID returns the CloudEvents `id` the relay span carries as
// messaging.message.id on the integration topic, as Publisher.Publish does;
// the analytics publisher sets none, so neither does the relay there. A
// value that does not decode yields no attribute rather than a failed
// send — the row is written as stored either way.
func relayMessageID(enc Encoded) string {
	if enc.Topic != Topic {
		return ""
	}
	event, err := cloudevents.Decode(enc.Value)
	if err != nil {
		return ""
	}
	return event.ID()
}

// Close releases the underlying writer.
func (s *RelaySink) Close() error {
	if w, ok := s.writer.(*kafkago.Writer); ok {
		return w.Close()
	}
	return nil
}
