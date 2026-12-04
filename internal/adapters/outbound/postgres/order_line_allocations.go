package postgres

import (
	"encoding/json"
	"fmt"

	"github.com/claudioed/order-management/internal/domain/order"
	"github.com/claudioed/order-management/internal/domain/shared"
)

// allocationRow is the JSONB shape of order_lines.allocations (ADR 0058).
type allocationRow struct {
	BinID       string `json:"bin_id"`
	ContainerID string `json:"container_id,omitempty"`
	Quantity    int    `json:"quantity"`
}

// allocationsColumn is the order_lines.allocations bind value: NULL (nil)
// when the line carries none, so a line without detail stores exactly what
// it stored before ADR 0058.
func allocationsColumn(l *order.OrderLine) []byte {
	a := l.Allocations()
	if len(a) == 0 {
		return nil
	}
	rows := make([]allocationRow, len(a))
	for i, x := range a {
		rows[i] = allocationRow{BinID: x.BinID, ContainerID: x.ContainerID, Quantity: x.Quantity}
	}
	raw, err := json.Marshal(rows)
	if err != nil { // plain strings and ints: cannot fail
		return nil
	}
	return raw
}

func decodeAllocations(raw []byte) ([]shared.LineAllocation, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	var rows []allocationRow
	if err := json.Unmarshal(raw, &rows); err != nil {
		return nil, fmt.Errorf("postgres: decode order_lines.allocations: %w", err)
	}
	out := make([]shared.LineAllocation, len(rows))
	for i, r := range rows {
		out[i] = shared.LineAllocation{BinID: r.BinID, ContainerID: r.ContainerID, Quantity: r.Quantity}
	}
	return out, nil
}
