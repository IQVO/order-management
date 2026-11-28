package main

import (
	"strings"
	"testing"
)

// ADR 0055 runtime refusal: Postgres (and Kafka where dialed) is the only
// runtime. A boot without DATABASE_URL must fail BEFORE telemetry, the
// listener or any dial, and the error must NAME the variable so a
// crash-looping pod's log says exactly what to fix. Mirrors
// inventory-storage's post-ADR-0042 cmd tests and cmd/a2a's
// loadBootConfig refusal tests.
func TestRunRefusesToBootWithoutDATABASE_URL(t *testing.T) {
	t.Setenv("DATABASE_URL", "")
	t.Setenv("EVENT_PUBLISHER", "log")
	err := run()
	if err == nil {
		t.Fatal("run() without DATABASE_URL must refuse to boot, never start on the in-memory adapters")
	}
	if !strings.Contains(err.Error(), "DATABASE_URL") {
		t.Fatalf("err = %v, want it to name DATABASE_URL", err)
	}
}

// Whitespace is treated as unset: the refusal names the same variable.
func TestRunRefusesToBootWithABlankDATABASE_URL(t *testing.T) {
	t.Setenv("DATABASE_URL", "   ")
	t.Setenv("EVENT_PUBLISHER", "log")
	err := run()
	if err == nil || !strings.Contains(err.Error(), "DATABASE_URL") {
		t.Fatalf("err = %v, want a boot error naming DATABASE_URL", err)
	}
}

// Kafka is dialed when EVENT_PUBLISHER=kafka: a broker-less boot must be
// refused up front, naming KAFKA_BROKERS (the old code silently defaulted
// to localhost:9092, a "healthy" deployment whose events went nowhere).
func TestRunRefusesToBootWithAKafkaPublisherAndNoBrokers(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://u:***@127.0.0.1:1/order_management?sslmode=disable")
	t.Setenv("EVENT_PUBLISHER", "kafka")
	t.Setenv("KAFKA_BROKERS", "")
	err := run()
	if err == nil {
		t.Fatal("run() with EVENT_PUBLISHER=kafka and no KAFKA_BROKERS must refuse to boot")
	}
	if !strings.Contains(err.Error(), "KAFKA_BROKERS") {
		t.Fatalf("err = %v, want it to name KAFKA_BROKERS", err)
	}
}
