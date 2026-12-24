package shared_test

import (
	"testing"

	"github.com/claudioed/order-management/internal/domain/shared"
)

// TestActivePathCandidate_AcceptsDemandSource pins the intake membership
// rule of ADR-0042 in the shared package itself. The order package's
// path_selection_intake_test.go already drives it through
// PathSelectionPolicy.Select, but the mutation gate measures coverage per
// package (go test -cover without -coverpkg), so that cross-package use
// does not count as covering active_path_candidate.go.
//
// Membership is exact equality against one entry of the intake list, in
// any position. The vocabulary is open: a source this context does not
// know is accepted when the intake lists it. A nil or empty intake is the
// documented "no demand source may select this path" and accepts nothing.
func TestActivePathCandidate_AcceptsDemandSource(t *testing.T) {
	const (
		order    = shared.DemandSourceCustomerOrder
		transfer = shared.DemandSource("STOCK_TRANSFER")
		relocate = shared.DemandSource("SLOT_RELOCATION")
		unknown  = shared.DemandSource("SOMETHING_NEW")
		listsIt  = "the intake lists it"
	)
	tests := []struct {
		name   string
		intake []shared.DemandSource
		source shared.DemandSource
		want   bool
	}{
		{"nil intake accepts nothing", nil, order, false},
		{"empty intake accepts nothing", []shared.DemandSource{}, order, false},
		{"single-entry intake, " + listsIt, []shared.DemandSource{order}, order, true},
		{"single-entry intake of another source", []shared.DemandSource{transfer}, order, false},
		{"two-entry intake, " + listsIt + " first", []shared.DemandSource{order, transfer}, order, true},
		{"two-entry intake, " + listsIt + " last", []shared.DemandSource{transfer, order}, order, true},
		{"two-entry intake without the source", []shared.DemandSource{transfer, relocate}, order, false},
		{"an unknown source, " + listsIt, []shared.DemandSource{order, unknown}, unknown, true},
		{"an unknown source, not listed", []shared.DemandSource{order, transfer}, unknown, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := shared.ActivePathCandidate{Intake: tt.intake}
			if got := c.AcceptsDemandSource(tt.source); got != tt.want {
				t.Fatalf("AcceptsDemandSource(%q) with intake %q = %v, want %v", tt.source, tt.intake, got, tt.want)
			}
		})
	}
}
