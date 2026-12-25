package kafkacatalog

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"
)

func TestParseCycleTime_WarnDoesNotQuoteTheValue(t *testing.T) {
	var logs bytes.Buffer
	if _, known := parseCycleTime(context.Background(), "s3cret", "PICK", slog.New(slog.NewJSONHandler(&logs, nil))); known {
		t.Fatal("an unparseable cycle time must be unknown")
	}
	if got := logs.String(); !strings.Contains(got, "PICK") || strings.Contains(got, "s3cret") {
		t.Errorf("warn = %s", got)
	}
}
