package shared_test

import (
	"slices"
	"testing"

	"pgregory.net/rapid"

	"github.com/claudioed/order-management/internal/domain/shared"
)

// propEligibilityInput is the raw input of NewEligibility, kept as the reference
// value the Eligibility must describe.
type propEligibilityInput struct {
	max         *int
	required    []string
	excluded    []string
	nonSortable bool
}

func drawEligibilityInput(t *rapid.T, label string) propEligibilityInput {
	attrs := rapid.SliceOfN(rapid.SampledFrom([]string{"hazmat", "fragile", "gift-wrap", ""}), 0, 3)
	in := propEligibilityInput{
		required:    attrs.Draw(t, label+" required"),
		excluded:    attrs.Draw(t, label+" excluded"),
		nonSortable: rapid.Bool().Draw(t, label+" nonSortable"),
	}
	if rapid.Bool().Draw(t, label+" hasMax") {
		v := rapid.IntRange(0, 3).Draw(t, label+" max")
		in.max = &v
	}
	return in
}

func (in propEligibilityInput) build() shared.Eligibility {
	return shared.NewEligibility(in.max, in.required, in.excluded, in.nonSortable)
}

// sameEligibilityInput is the reference oracle for Equal: field-by-field equality
// of the inputs, where an empty and a nil attribute list are the same list.
func sameEligibilityInput(a, b propEligibilityInput) bool {
	sameMax := (a.max == nil) == (b.max == nil) && (a.max == nil || *a.max == *b.max)
	return sameMax && a.nonSortable == b.nonSortable && slices.Equal(a.required, b.required) && slices.Equal(a.excluded, b.excluded)
}

// TestPropEligibilityEqualMatchesTheOracle: Equal agrees with field-by-field
// equality of the constructor inputs, and is reflexive and symmetric.
func TestPropEligibilityEqualMatchesTheOracle(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		a, b := drawEligibilityInput(t, "a"), drawEligibilityInput(t, "b")
		ea, eb := a.build(), b.build()
		if got, want := ea.Equal(eb), sameEligibilityInput(a, b); got != want {
			t.Fatalf("Equal = %v, oracle %v (a=%+v b=%+v)", got, want, a, b)
		}
		if ea.Equal(eb) != eb.Equal(ea) {
			t.Fatalf("Equal is not symmetric")
		}
		if !ea.Equal(a.build()) {
			t.Fatalf("Equal is not reflexive")
		}
	})
}

// TestPropEligibilityIsAValue: the accessors return what was passed in, and neither
// mutating the caller's inputs afterwards nor mutating what an accessor returned
// changes the Eligibility.
func TestPropEligibilityIsAValue(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		in := drawEligibilityInput(t, "in")
		keep := propEligibilityInput{required: slices.Clone(in.required), excluded: slices.Clone(in.excluded), nonSortable: in.nonSortable}
		if in.max != nil {
			v := *in.max
			keep.max = &v
		}
		e := in.build()
		if in.max != nil {
			*in.max += 10
		}
		if len(in.required) > 0 {
			in.required[0] = "mutated"
		}
		if r := e.RequiredProductAttributes(); len(r) > 0 {
			r[0] = "mutated"
		}
		if x := e.ExcludedProductAttributes(); len(x) > 0 {
			x[0] = "mutated"
		}
		if m := e.MaxUnitsPerLine(); m != nil {
			*m += 10
		}
		got := propEligibilityInput{max: e.MaxUnitsPerLine(), required: e.RequiredProductAttributes(), excluded: e.ExcludedProductAttributes(), nonSortable: e.NonSortable()}
		if !sameEligibilityInput(got, keep) {
			t.Fatalf("Eligibility = %+v, want the constructor input %+v", got, keep)
		}
	})
}

// TestPropAcceptsDemandSourceIsMembership: a candidate accepts exactly the demand
// sources listed in its Intake.
func TestPropAcceptsDemandSourceIsMembership(t *testing.T) {
	sources := []shared.DemandSource{shared.DemandSourceCustomerOrder, "REPLENISHMENT", "TRANSFER", ""}
	rapid.Check(t, func(t *rapid.T) {
		intake := rapid.SliceOfN(rapid.SampledFrom(sources), 0, 4).Draw(t, "intake")
		probe := rapid.SampledFrom(sources).Draw(t, "probe")
		c := shared.ActivePathCandidate{PathId: "pick", Intake: intake}
		if got, want := c.AcceptsDemandSource(probe), slices.Contains(intake, probe); got != want {
			t.Fatalf("AcceptsDemandSource(%q) over %v = %v, want %v", probe, intake, got, want)
		}
	})
}
