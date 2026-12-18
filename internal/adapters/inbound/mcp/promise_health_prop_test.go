package mcp

import (
	"math"
	"strings"
	"testing"

	"pgregory.net/rapid"

	"github.com/claudioed/order-management/internal/domain/shared"
)

func genHealthRows(t *rapid.T) []PromiseHealthRow {
	return rapid.SliceOfN(rapid.Custom(func(t *rapid.T) PromiseHealthRow {
		capb, lead, net := rapid.IntRange(0, 9).Draw(t, "cap"), rapid.IntRange(0, 9).Draw(t, "lead"), rapid.IntRange(0, 9).Draw(t, "net")
		return PromiseHealthRow{
			PromiseBasisCapability: capb, PromiseBasisLeadTime: lead, PromiseBasisNetwork: net,
			OrdersSplitShipment:       rapid.IntRange(0, capb+lead+net).Draw(t, "split"),
			OrdersRepromised:          rapid.IntRange(0, 5).Draw(t, "repromised"),
			PromiseToCutoffGapSeconds: float64(rapid.IntRange(-600, 7200).Draw(t, "gap")),
			PromiseToCutoffGapSamples: rapid.IntRange(0, 6).Draw(t, "samples"),
		}
	}), 0, 8).Draw(t, "rows")
}

// healthSums are the plain sums an aggregate must reproduce.
type healthSums struct {
	capb, lead, net, split, repro, samples int
	weighted, lo, hi                       float64
}

func sumHealthRows(rows []PromiseHealthRow) healthSums {
	s := healthSums{lo: math.Inf(1), hi: math.Inf(-1)}
	for _, r := range rows {
		s.capb += r.PromiseBasisCapability
		s.lead += r.PromiseBasisLeadTime
		s.net += r.PromiseBasisNetwork
		s.split += r.OrdersSplitShipment
		s.repro += r.OrdersRepromised
		if r.PromiseToCutoffGapSamples > 0 {
			s.samples += r.PromiseToCutoffGapSamples
			s.weighted += r.PromiseToCutoffGapSeconds * float64(r.PromiseToCutoffGapSamples)
			s.lo, s.hi = math.Min(s.lo, r.PromiseToCutoffGapSeconds), math.Max(s.hi, r.PromiseToCutoffGapSeconds)
		}
	}
	return s
}

func checkHealthCounts(t *rapid.T, got promiseHealthDTO, s healthSums) {
	total := s.capb + s.lead + s.net
	if got.PromiseBasisCapability != s.capb || got.PromiseBasisLeadTime != s.lead || got.PromiseBasisNetwork != s.net ||
		got.OrdersAllocatedTotal != total || got.OrdersSplitShipment != s.split || got.OrdersRepromised != s.repro {
		t.Fatalf("counts = %+v, want %+v (total %d)", got, s, total)
	}
	wantSplit, wantRepro := 0.0, 0.0
	if total > 0 {
		wantSplit, wantRepro = float64(s.split)/float64(total), float64(s.repro)/float64(total)
	}
	if got.SplitShipmentRate != wantSplit || got.RepromiseRate != wantRepro {
		t.Fatalf("rates = (%v, %v), want (%v, %v)", got.SplitShipmentRate, got.RepromiseRate, wantSplit, wantRepro)
	}
}

func checkHealthGap(t *rapid.T, got promiseHealthDTO, s healthSums) {
	if s.samples == 0 {
		if got.PromiseToCutoffGapSeconds != 0 {
			t.Fatalf("gap with no samples = %v, want 0", got.PromiseToCutoffGapSeconds)
		}
		return
	}
	g := got.PromiseToCutoffGapSeconds
	if g < s.lo-1e-9 || g > s.hi+1e-9 || math.Abs(g-s.weighted/float64(s.samples)) > 1e-9 {
		t.Fatalf("gap = %v, want the weighted mean %v within [%v,%v]", g, s.weighted/float64(s.samples), s.lo, s.hi)
	}
}

// TestPropAggregatePromiseHealth: totals are the plain sums, the rates are count/total (0 for
// an empty window), the gap is the sample-weighted mean (bounded by the rows' own gaps, 0
// with no samples), and the answer does not depend on row order.
func TestPropAggregatePromiseHealth(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		rows := genHealthRows(t)
		got := aggregatePromiseHealth(rows)
		s := sumHealthRows(rows)
		checkHealthCounts(t, got, s)
		checkHealthGap(t, got, s)

		rev := make([]PromiseHealthRow, len(rows))
		for i, r := range rows {
			rev[len(rows)-1-i] = r
		}
		if r := aggregatePromiseHealth(rev); r.OrdersAllocatedTotal != got.OrdersAllocatedTotal ||
			math.Abs(r.PromiseToCutoffGapSeconds-got.PromiseToCutoffGapSeconds) > 1e-9 {
			t.Fatalf("aggregate depends on row order: %+v vs %+v", r, got)
		}
	})
}

// FuzzParseOrderResourceURI: only warehouse://order-management/orders/{id} with a non-empty,
// slash-free id is accepted, and then the id is exactly the remainder; an accepted URI is
// reproduced by joining the prefix and the id.
func FuzzParseOrderResourceURI(f *testing.F) {
	const prefix = "warehouse://order-management/orders/"
	for _, s := range []string{"", prefix, prefix + "ORD-1", prefix + "a/b", prefix + "/", "warehouse://order-management/orders", "http://x/ORD-1", prefix + "%2F", prefix + "ORD 1\n"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, uri string) {
		id, err := parseOrderResourceURI(uri)
		rest := strings.TrimPrefix(uri, prefix)
		want := strings.HasPrefix(uri, prefix) && rest != "" && !strings.Contains(rest, "/")
		if (err == nil) != want {
			t.Fatalf("parseOrderResourceURI(%q) err = %v, want accepted=%v", uri, err, want)
		}
		if err == nil {
			if string(id) != rest || prefix+string(id) != uri {
				t.Fatalf("parseOrderResourceURI(%q) = %q", uri, id)
			}
			if _, e := shared.NewOrderId(string(id)); e != nil {
				t.Fatalf("accepted id %q is not a valid OrderId", id)
			}
		}
	})
}
