package kafkacptschedule

import (
	"strings"
	"testing"
)

func TestParseLocalTime_ErrorDoesNotQuoteTheValue(t *testing.T) {
	_, _, err := parseLocalTime("s3cret")
	if err == nil || strings.Contains(err.Error(), "s3cret") {
		t.Errorf("error = %v", err)
	}
}
