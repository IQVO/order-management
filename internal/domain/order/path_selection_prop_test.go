package order_test

import (
	"slices"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/order-management/internal/domain/order"
	"github.com/claudioed/order-management/internal/domain/shared"
)

type propCatalogue struct{ active []shared.ActivePathCandidate }

func (c propCatalogue) Eligibility(shared.PathId) (shared.Eligibility, bool) {
	return shared.Eligibility{}, false
}
func (c propCatalogue) ListActive() []shared.ActivePathCandidate { return c.active }

var propAttrs = []string{"hazmat", "fragile", "giftWrap", "oversize"}

func genCandidate(t *rapid.T, id string) shared.ActivePathCandidate {
	var maxUnits *int
	if rapid.Bool().Draw(t, "bounded") {
		m := rapid.IntRange(1, 6).Draw(t, "max")
		maxUnits = &m
	}
	pick := func(label string) []string {
		return rapid.SliceOfNDistinct(rapid.SampledFrom(propAttrs), 0, 2, func(s string) string { return s }).Draw(t, label)
	}
	var intake []shared.DemandSource
	if rapid.Bool().Draw(t, "customer intake") {
		intake = append(intake, shared.DemandSourceCustomerOrder)
	}
	if rapid.Bool().Draw(t, "other intake") {
		intake = append(intake, "STOCK_TRANSFER")
	}
	return shared.ActivePathCandidate{
		PathId:         shared.PathId(id),
		CycleTimeP95:   time.Duration(rapid.IntRange(1, 4).Draw(t, "p95")) * time.Minute,
		CycleTimeKnown: rapid.Bool().Draw(t, "known"),
		Eligibility:    shared.NewEligibility(maxUnits, pick("required"), pick("excluded"), false),
		Intake:         intake,
	}
}

// propEligible restates the eligibility rule: quantity within the cap, every required
// attribute present, no excluded one present.
func propEligible(e shared.Eligibility, qty int, attrs []string) bool {
	has := func(a string) bool {
		for _, x := range attrs {
			if x == a {
				return true
			}
		}
		return false
	}
	if m := e.MaxUnitsPerLine(); m != nil && qty > *m {
		return false
	}
	for _, r := range e.RequiredProductAttributes() {
		if !has(r) {
			return false
		}
	}
	for _, x := range e.ExcludedProductAttributes() {
		if has(x) {
			return false
		}
	}
	return true
}

// better reports whether a ranks strictly ahead of b: known cycle time first, then the
// shorter P95, then the lower path id.
func propBetter(a, b shared.ActivePathCandidate) bool {
	if a.CycleTimeKnown != b.CycleTimeKnown {
		return a.CycleTimeKnown
	}
	if a.CycleTimeKnown && a.CycleTimeP95 != b.CycleTimeP95 {
		return a.CycleTimeP95 < b.CycleTimeP95
	}
	return a.PathId < b.PathId
}

// splitCandidates returns the CUSTOMER_ORDER entry points and, among them, the ones the
// line (qty, attrs) is eligible for.
func splitCandidates(cands []shared.ActivePathCandidate, qty int, attrs []string) (entry, eligible []shared.ActivePathCandidate) {
	for _, c := range cands {
		if !c.AcceptsDemandSource(shared.DemandSourceCustomerOrder) {
			continue
		}
		entry = append(entry, c)
		if propEligible(c.Eligibility, qty, attrs) {
			eligible = append(eligible, c)
		}
	}
	return entry, eligible
}

// checkSelection compares Select's answer with the ranking oracle.
func checkSelection(t *rapid.T, got shared.PathId, ok bool, entry, eligible []shared.ActivePathCandidate) {
	if len(entry) == 0 {
		if !ok || got != shared.DefaultPathId {
			t.Fatalf("no entry points: got (%q,%v), want the default path", got, ok)
		}
		return
	}
	if len(eligible) == 0 {
		if ok || got != "" {
			t.Fatalf("no eligible entry point: got (%q,%v), want rejection", got, ok)
		}
		return
	}
	if !ok {
		t.Fatalf("an eligible entry point exists but Select rejected the line")
	}
	idx := slices.IndexFunc(eligible, func(c shared.ActivePathCandidate) bool { return c.PathId == got })
	if idx < 0 {
		t.Fatalf("Select returned %q, not an eligible CUSTOMER_ORDER entry point", got)
	}
	for _, c := range eligible {
		if propBetter(c, eligible[idx]) {
			t.Fatalf("Select returned %q but %q ranks ahead of it", got, c.PathId)
		}
	}
}

// TestPropPathSelection: Select returns a CUSTOMER_ORDER entry point the line is eligible
// for that no other eligible entry point outranks; with none declaring CUSTOMER_ORDER (or a
// nil catalogue) it fails open to the default path; with entry points but none eligible it
// rejects (ok=false); the result does not depend on the catalogue's list order.
func TestPropPathSelection(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		cands := make([]shared.ActivePathCandidate, rapid.IntRange(0, 6).Draw(t, "n"))
		for i := range cands {
			cands[i] = genCandidate(t, string(rune('a'+i))+"-path")
		}
		qty := rapid.IntRange(1, 8).Draw(t, "qty")
		attrs := rapid.SliceOfNDistinct(rapid.SampledFrom(propAttrs[:2]), 0, 2, func(s string) string { return s }).Draw(t, "attrs")
		gift := rapid.Bool().Draw(t, "gift")

		got, ok := order.PathSelectionPolicy{}.Select("SKU", qty, gift, attrs, propCatalogue{cands})

		effective := slices.Clone(attrs)
		if gift {
			effective = append(effective, "giftWrap")
		}
		entry, eligible := splitCandidates(cands, qty, effective)
		checkSelection(t, got, ok, entry, eligible)

		rev := slices.Clone(cands)
		slices.Reverse(rev)
		if g2, ok2 := (order.PathSelectionPolicy{}).Select("SKU", qty, gift, attrs, propCatalogue{rev}); g2 != got || ok2 != ok {
			t.Fatalf("result depends on catalogue order: (%q,%v) vs (%q,%v)", got, ok, g2, ok2)
		}
	})
	if p, ok := (order.PathSelectionPolicy{}).Select("SKU", 1, false, nil, nil); !ok || p != shared.DefaultPathId {
		t.Fatalf("nil catalogue: got (%q,%v), want the default path", p, ok)
	}
}
