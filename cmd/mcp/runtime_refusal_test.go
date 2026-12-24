package main

import (
	"strings"
	"testing"
)

// ADR 0055 runtime refusal: this binary has no in-memory mode for orders.
// A boot without DATABASE_URL must fail BEFORE telemetry, the listener or
// any dial, and the error must NAME the variable. Mirrors cmd/order's
// TestRunRefusesToBootWithoutDATABASE_URL and cmd/a2a's loadBootConfig
// refusal tests.
func TestRunRefusesToBootWithoutDATABASE_URL(t *testing.T) {
	t.Setenv("DATABASE_URL", "")
	err := run()
	if err == nil {
		t.Fatal("run() without DATABASE_URL must refuse to boot, never start on the in-memory repo")
	}
	if !strings.Contains(err.Error(), "DATABASE_URL") {
		t.Fatalf("err = %v, want it to name DATABASE_URL", err)
	}
}
