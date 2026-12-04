package main

import (
	"fmt"
	"strings"
)

// allocationDetailModeEnv is ADR 0058's switch: "off" (default, today's
// OrderAllocated bytes and rows) or "on" (store the reservation's bins and
// containers and carry them on OrderAllocated/OrderPartiallyAllocated lines).
const allocationDetailModeEnv = "ALLOCATION_DETAIL_MODE"

// parseAllocationDetailMode validates the raw value; anything but off/on
// refuses to boot rather than silently meaning off.
func parseAllocationDetailMode(raw string) (bool, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "off":
		return false, nil
	case "on":
		return true, nil
	default:
		return false, fmt.Errorf("%s=%q: want \"off\" or \"on\"", allocationDetailModeEnv, raw)
	}
}
