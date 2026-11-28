package main

import (
	"strings"
	"testing"
)

// ADR 0056 runtime refusal, extending ADR 0055's rule from cmd/order: the
// projector dials only configured brokers. A boot without KAFKA_BROKERS must
// fail BEFORE telemetry, the admin listener or any dial, and the error must
// NAME the variable so a crash-looping pod's log says exactly what to fix
// (the old code silently defaulted to localhost:9092, a "healthy" deployment
// whose analytics topic was never consumed). Mirrors cmd/order's
// TestRunRefusesToBootWithAKafkaPublisherAndNoBrokers.
func TestRunRefusesToBootWithoutKafkaBrokers(t *testing.T) {
	t.Setenv("ANALYTICS_DATABASE_URL", "postgres://u:***@127.0.0.1:1/order_analytics?sslmode=disable")
	t.Setenv("KAFKA_BROKERS", "")
	err := run()
	if err == nil {
		t.Fatal("run() without KAFKA_BROKERS must refuse to boot, never dial a default localhost broker")
	}
	if !strings.Contains(err.Error(), "KAFKA_BROKERS") {
		t.Fatalf("err = %v, want it to name KAFKA_BROKERS", err)
	}
}

// A blank or comma-only list is treated as unset: the refusal names the
// same variable.
func TestRunRefusesToBootWithABlankKafkaBrokers(t *testing.T) {
	for _, raw := range []string{"   ", ",", " , "} {
		t.Run(raw, func(t *testing.T) {
			t.Setenv("ANALYTICS_DATABASE_URL", "postgres://u:***@127.0.0.1:1/order_analytics?sslmode=disable")
			t.Setenv("KAFKA_BROKERS", raw)
			err := run()
			if err == nil || !strings.Contains(err.Error(), "KAFKA_BROKERS") {
				t.Fatalf("KAFKA_BROKERS=%q: err = %v, want a boot error naming KAFKA_BROKERS", raw, err)
			}
		})
	}
}

// The analytical database stays mandatory and is checked first, before
// telemetry (as cmd/order's validateBootEnv does for DATABASE_URL).
func TestRunRefusesToBootWithoutAnalyticsDatabaseURL(t *testing.T) {
	t.Setenv("ANALYTICS_DATABASE_URL", "")
	t.Setenv("KAFKA_BROKERS", "")
	err := run()
	if err == nil {
		t.Fatal("run() without ANALYTICS_DATABASE_URL must refuse to boot")
	}
	if !strings.Contains(err.Error(), "ANALYTICS_DATABASE_URL") {
		t.Fatalf("err = %v, want it to name ANALYTICS_DATABASE_URL", err)
	}
}
