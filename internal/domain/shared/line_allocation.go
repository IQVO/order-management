package shared

// LineAllocation is one draw of a reservation: the bin, the container (tote
// licence plate, empty when the stock sits in no container) and the
// quantity. It mirrors inventory-storage's Allocation (ADR 0054) minus the
// stock unit id, which this context never needs (ADR 0058).
type LineAllocation struct {
	BinID       string
	ContainerID string
	Quantity    int
}
