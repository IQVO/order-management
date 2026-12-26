package kafka

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	kafkago "github.com/segmentio/kafka-go"
)

// A poison message must not copy its payload into the log, the spans or the
// dead-letter headers; the dead-lettered value itself stays byte-identical.
func TestPoisonMessage_PayloadStaysOutOfTelemetry(t *testing.T) {
	const head = `{"specversion":"1.0","id":"e1","source":"/s","type":"` + pcTypeShort + `",`
	for name, value := range map[string]string{
		"wrong type":       head + `"data":{"window_start":"s3cret@example.com"}}`,
		"not an object":    head + `"data":"s3cret@example.com"}`,
		"subject mismatch": head + `"subject":"s3cret@example.com","data":{"plan_id":"p1"}}`,
		"bad envelope":     head + `"time":"s3cret@example.com"}`,
	} {
		t.Run(name, func(t *testing.T) {
			rec := recordSpans(t)
			var logs bytes.Buffer
			f := newKPCFixture()
			f.consumer.logger = slog.New(slog.NewJSONHandler(&logs, nil))

			if err := f.consumer.handleMessage(context.Background(), kafkago.Message{Value: []byte(value)}); err != nil {
				t.Fatalf("handleMessage: %v", err)
			}
			if f.dlq.count() != 1 {
				t.Fatalf("dead-lettered = %d, want 1", f.dlq.count())
			}
			telemetry := logs.String()
			for _, h := range f.dlq.msgs[0].Headers {
				telemetry += " " + string(h.Value)
			}
			for _, s := range rec.Ended() {
				telemetry += fmt.Sprint(" ", s.Status().Description, s.Attributes(), s.Events())
			}
			if strings.Contains(telemetry, "s3cret") {
				t.Errorf("payload leaked: %s", telemetry)
			}
		})
	}
}
