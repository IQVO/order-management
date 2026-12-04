package main

import "testing"

func TestParseAllocationDetailMode(t *testing.T) {
	for raw, want := range map[string]bool{"": false, "off": false, " OFF ": false, "on": true, " On ": true} {
		got, err := parseAllocationDetailMode(raw)
		if err != nil || got != want {
			t.Errorf("parseAllocationDetailMode(%q) = %v, %v; want %v, nil", raw, got, err, want)
		}
	}
	for _, raw := range []string{"true", "1", "kafka", "yes"} {
		if _, err := parseAllocationDetailMode(raw); err == nil {
			t.Errorf("parseAllocationDetailMode(%q): want a refusal to boot", raw)
		}
	}
}
