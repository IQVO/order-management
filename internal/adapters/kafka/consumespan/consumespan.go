// Package consumespan is the consumer span of the read-model consumers that
// replay a topic from the start on every boot.
package consumespan

import (
	"context"
	"errors"

	"github.com/claudioed/order-management/internal/application/errdesc"

	kafkago "github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"
	"go.opentelemetry.io/otel/trace"
)

// Process runs handle for msg inside a "kafka.consume <topic>" consumer span
// whose remote parent is the producer context in the message headers, and
// records handle's error on it.
//
// live is false while the consumer is still replaying the topic's history:
// those messages get no span (every boot would otherwise append thousands of
// spans to long-finished traces), except one that fails.
//
// The returned context carries the span (when there is one), so the caller's
// log line about the message gets its trace_id and span_id.
func Process(ctx context.Context, tracerName string, msg kafkago.Message, live bool, handle func(context.Context) error) (context.Context, error) {
	if !live {
		err := handle(ctx)
		if err == nil {
			return ctx, nil
		}
		spanCtx, span := start(ctx, tracerName, msg)
		fail(span, err)
		span.End()
		return spanCtx, err
	}

	spanCtx, span := start(ctx, tracerName, msg)
	defer span.End()
	err := handle(spanCtx)
	if err != nil {
		fail(span, err)
	}
	return spanCtx, err
}

func start(ctx context.Context, tracerName string, msg kafkago.Message) (context.Context, trace.Span) {
	carrier := propagation.MapCarrier{}
	for _, h := range msg.Headers {
		carrier[h.Key] = string(h.Value)
	}
	return otel.Tracer(tracerName).Start(otel.GetTextMapPropagator().Extract(ctx, carrier),
		"kafka.consume "+msg.Topic,
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(
			semconv.MessagingSystemKafka,
			semconv.MessagingDestinationName(msg.Topic),
			semconv.MessagingOperationName("process"),
		),
	)
}

func fail(span trace.Span, err error) {
	span.RecordError(errors.New(errdesc.Safe(err)))
	span.SetStatus(codes.Error, errdesc.Safe(err))
}
