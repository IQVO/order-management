package order_test

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/order-management/internal/domain/order"
)

var propEpoch = time.Date(2026, 10, 5, 0, 0, 0, 0, time.UTC)

func propAt(sec int) time.Time { return propEpoch.Add(time.Duration(sec) * time.Second) }

// genWindow draws a VALID planned-capacity window for plan "p1" (status, successor
// and timestamps always satisfy Validate).
func genWindow(t *rapid.T, label string) order.PlannedCapacityWindow {
	status := rapid.SampledFrom([]order.PlannedCapacityStatus{
		order.PlannedCapacityDraft, order.PlannedCapacityPublished, order.PlannedCapacitySuperseded,
	}).Draw(t, label+".status")
	start := rapid.IntRange(0, 50).Draw(t, label+".start")
	w := order.PlannedCapacityWindow{
		PlanID:             "p1",
		Location:           rapid.SampledFrom([]string{"SIM1", "SIM2"}).Draw(t, label+".loc"),
		SiteID:             rapid.SampledFrom([]string{"", "", "S1", "S2"}).Draw(t, label+".site"),
		Start:              propAt(start),
		End:                propAt(start + rapid.IntRange(1, 30).Draw(t, label+".len")),
		AssignedDemand:     float64(rapid.IntRange(0, 100).Draw(t, label+".demand")),
		CapacityOverWindow: float64(rapid.IntRange(0, 100).Draw(t, label+".cap")),
		Shortage:           float64(rapid.IntRange(0, 20).Draw(t, label+".short")),
		Status:             status,
		AsOf:               propAt(rapid.IntRange(1, 40).Draw(t, label+".asof")),
	}
	if status == order.PlannedCapacitySuperseded {
		w.SupersededBy = "p2"
	}
	return w
}

// applyWindow is the read-model write the consumer's store performs: keep the stored row
// unless the incoming one supersedes it, then store ReplacementOf.
func applyWindow(prev *order.PlannedCapacityWindow, w order.PlannedCapacityWindow) *order.PlannedCapacityWindow {
	if prev == nil {
		return &w
	}
	if !w.Supersedes(*prev) {
		return prev
	}
	next := w.ReplacementOf(*prev)
	return &next
}

func windowStep(t *rapid.T, prev *order.PlannedCapacityWindow, w order.PlannedCapacityWindow) *order.PlannedCapacityWindow {
	next := applyWindow(prev, w)
	if prev != nil {
		checkWindowTransition(t, *prev, *next, w)
	}
	return next
}

func checkWindowTransition(t *rapid.T, prev, next, w order.PlannedCapacityWindow) {
	if prev.Status == order.PlannedCapacitySuperseded && next != prev {
		t.Fatalf("a SUPERSEDED row changed: %+v -> %+v (incoming %+v)", prev, next, w)
	}
	if prev.Status == order.PlannedCapacityPublished && next.Status == order.PlannedCapacityDraft {
		t.Fatalf("a PUBLISHED plan was un-published by %+v", w)
	}
	if prev.SiteID != "" && next.SiteID == "" {
		t.Fatalf("site id %q was erased by %+v", prev.SiteID, w)
	}
	if next.Status != order.PlannedCapacitySuperseded && next.AsOf.Before(prev.AsOf) {
		t.Fatalf("a live row went back in time: %v -> %v", prev.AsOf, next.AsOf)
	}
	superseding := next.Status == order.PlannedCapacitySuperseded && prev.Status != order.PlannedCapacitySuperseded
	if superseding && (next.Location != prev.Location || next.Shortage != prev.Shortage || !next.Start.Equal(prev.Start) || !next.End.Equal(prev.End)) {
		t.Fatalf("superseding lost the stored facts: %+v -> %+v", prev, next)
	}
}

// TestPropPlannedCapacityReadModelUpdates: replaying any sequence of events for one plan
// through Supersedes/ReplacementOf never un-supersedes or un-publishes a plan, never erases
// a site id or moves a live row back in time, SUPERSEDED wins over everything whatever the
// delivery order, and a redelivered event changes nothing.
func TestPropPlannedCapacityReadModelUpdates(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		events := rapid.SliceOfN(rapid.Custom(func(t *rapid.T) order.PlannedCapacityWindow { return genWindow(t, "ev") }), 1, 8).Draw(t, "events")
		var row *order.PlannedCapacityWindow
		anySuperseded := false
		for _, w := range events {
			row = windowStep(t, row, w)
			anySuperseded = anySuperseded || w.Status == order.PlannedCapacitySuperseded
			again := windowStep(t, row, w) // redelivery of the same event
			if *again != *row {
				t.Fatalf("redelivering %+v changed the row: %+v -> %+v", w, *row, *again)
			}
		}
		if anySuperseded != (row.Status == order.PlannedCapacitySuperseded) {
			t.Fatalf("anySuperseded=%v but the final row is %s", anySuperseded, row.Status)
		}
	})
}

// TestPropPlannedCapacityValidate: a window drawn valid validates, and every single-field
// corruption is rejected with the deterministic ErrInvalidPlannedCapacity.
func TestPropPlannedCapacityValidate(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		w := genWindow(t, "w")
		if err := w.Validate(); err != nil {
			t.Fatalf("valid window rejected: %v (%+v)", err, w)
		}
		breakers := map[string]func(order.PlannedCapacityWindow) order.PlannedCapacityWindow{
			"empty plan":     func(w order.PlannedCapacityWindow) order.PlannedCapacityWindow { w.PlanID = ""; return w },
			"empty location": func(w order.PlannedCapacityWindow) order.PlannedCapacityWindow { w.Location = ""; return w },
			"zero start":     func(w order.PlannedCapacityWindow) order.PlannedCapacityWindow { w.Start = time.Time{}; return w },
			"zero end":       func(w order.PlannedCapacityWindow) order.PlannedCapacityWindow { w.End = time.Time{}; return w },
			"empty window":   func(w order.PlannedCapacityWindow) order.PlannedCapacityWindow { w.End = w.Start; return w },
			"inverted window": func(w order.PlannedCapacityWindow) order.PlannedCapacityWindow {
				w.End = w.Start.Add(-time.Second)
				return w
			},
			"negative demand": func(w order.PlannedCapacityWindow) order.PlannedCapacityWindow { w.AssignedDemand = -1; return w },
			"negative cap":    func(w order.PlannedCapacityWindow) order.PlannedCapacityWindow { w.CapacityOverWindow = -0.5; return w },
			"negative short":  func(w order.PlannedCapacityWindow) order.PlannedCapacityWindow { w.Shortage = -1; return w },
			"unknown status":  func(w order.PlannedCapacityWindow) order.PlannedCapacityWindow { w.Status = "ARCHIVED"; return w },
			"no event time":   func(w order.PlannedCapacityWindow) order.PlannedCapacityWindow { w.AsOf = time.Time{}; return w },
			"superseded by nobody": func(w order.PlannedCapacityWindow) order.PlannedCapacityWindow {
				w.Status, w.SupersededBy = order.PlannedCapacitySuperseded, ""
				return w
			},
			"superseded by itself": func(w order.PlannedCapacityWindow) order.PlannedCapacityWindow {
				w.Status, w.SupersededBy = order.PlannedCapacitySuperseded, w.PlanID
				return w
			},
		}
		for name, br := range breakers {
			if err := br(w).Validate(); !errors.Is(err, order.ErrInvalidPlannedCapacity) {
				t.Fatalf("%s: Validate = %v, want ErrInvalidPlannedCapacity", name, err)
			}
		}
	})
}

// TestPropWindowOverlapsIsHalfOpenIntersection: Overlaps equals "the two half-open
// second intervals share an instant", checked by enumerating the instants.
func TestPropWindowOverlapsIsHalfOpenIntersection(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		s := rapid.IntRange(0, 12).Draw(t, "s")
		// Windows are valid ones (end after start; Validate rejects the rest). The QUERY
		// interval may be empty or inverted, which overlaps nothing.
		e := rapid.IntRange(s+1, 13).Draw(t, "e")
		from := rapid.IntRange(0, 12).Draw(t, "from")
		until := rapid.IntRange(0, 12).Draw(t, "until")
		w := order.PlannedCapacityWindow{Start: propAt(s), End: propAt(e)}
		shared := false
		for sec := 0; sec < 14; sec++ {
			if sec >= s && sec < e && sec >= from && sec < until {
				shared = true
			}
		}
		// An empty or inverted query interval overlaps nothing (documented).
		if got := w.Overlaps(propAt(from), propAt(until)); got != shared {
			t.Fatalf("[%d,%d) vs [%d,%d): Overlaps = %v, instants say %v", s, e, from, until, got, shared)
		}
	})
}

// drawConstraintOrder builds an order promised to the given cutoffs (none = no promise yet),
// cancelled or not.
func drawConstraintOrder(t *rapid.T) (o *order.Order, cutoffs []time.Time, cancelled bool) {
	cancelled = rapid.Bool().Draw(t, "cancelled")
	status := order.LinePending
	if cancelled {
		status = order.LineCancelled
	}
	o = order.Rehydrate(order.OrderSnapshot{ID: "o", Lines: []*order.OrderLine{order.RehydrateOrderLine(1, "S", 1, "pick", false, status, nil)}})
	for _, c := range rapid.SliceOfN(rapid.IntRange(0, 60), 0, 3).Draw(t, "cutoffs") {
		cutoffs = append(cutoffs, propAt(c))
	}
	groups := make([]order.PromiseGroup, len(cutoffs))
	for i, c := range cutoffs {
		groups[i] = order.PromiseGroup{LineNos: []int{1}, Promise: order.Promise{CutoffAt: c, Basis: order.BasisLeadTime}}
	}
	if len(groups) > 0 {
		o.SetPromiseGroups(groups)
	}
	return o, cutoffs, cancelled
}

// drawConstraintWindows draws windows that are mostly published shortages at the queried
// location with few distinct starts, so overlaps and equal-start ties are common.
func drawConstraintWindows(t *rapid.T) []order.PlannedCapacityWindow {
	windows := make([]order.PlannedCapacityWindow, rapid.IntRange(0, 6).Draw(t, "n"))
	for i := range windows {
		w := genWindow(t, "w")
		w.PlanID = string(rune('a' + rapid.IntRange(0, 5).Draw(t, "id")))
		if rapid.Float64Range(0, 1).Draw(t, "published?") < 0.8 {
			w.Status, w.SupersededBy, w.SiteID = order.PlannedCapacityPublished, "", ""
			w.Shortage = float64(rapid.IntRange(1, 9).Draw(t, "shortage"))
		}
		w.Start = propAt(rapid.IntRange(0, 3).Draw(t, "start"))
		w.End = w.Start.Add(time.Duration(rapid.IntRange(1, 30).Draw(t, "len")) * time.Second)
		windows[i] = w
	}
	return windows
}

// wantConstraints is the oracle: published shortages at the site that share a second with
// [now, cutoff) for some cutoff, ordered by start then plan id.
func wantConstraints(windows []order.PlannedCapacityWindow, cutoffs []time.Time, now time.Time, site string) []order.PlannedCapacityWindow {
	var want []order.PlannedCapacityWindow
	for _, w := range windows {
		atSite := w.SiteID == site || (w.SiteID == "" && w.Location == site)
		if w.Status != order.PlannedCapacityPublished || w.Shortage <= 0 || !atSite {
			continue
		}
		if slices.ContainsFunc(cutoffs, func(c time.Time) bool { return overlapsBySecond(w, now, c) }) {
			want = append(want, w)
		}
	}
	slices.SortStableFunc(want, func(a, b order.PlannedCapacityWindow) int {
		if c := a.Start.Compare(b.Start); c != 0 {
			return c
		}
		return strings.Compare(a.PlanID, b.PlanID)
	})
	return want
}

// TestPropCapacityConstraints: CapacityConstraints returns exactly the PUBLISHED shortage
// windows at the site whose [start,end) overlaps [now, cutoff) for some promised cutoff,
// ordered by start then plan id, and nothing for a cancelled or promise-less order.
func TestPropCapacityConstraints(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		o, cutoffs, cancelled := drawConstraintOrder(t)
		now := propAt(rapid.IntRange(0, 30).Draw(t, "now"))
		site := rapid.SampledFrom([]string{"SIM1", "SIM1", "SIM1", "SIM2", "S1"}).Draw(t, "site")
		windows := drawConstraintWindows(t)

		got := order.CapacityConstraints(o, now, site, windows)
		var want []order.PlannedCapacityWindow
		if !cancelled {
			want = wantConstraints(windows, cutoffs, now, site)
		}
		if len(got) != len(want) || !slices.Equal(got, want) && len(want) > 0 {
			t.Fatalf("CapacityConstraints = %+v\nwant %+v", got, want)
		}
	})
}

// overlapsBySecond: do [w.Start,w.End) and [from,until) share a whole second (instants
// enumerated, an independent oracle for the half-open rule).
func overlapsBySecond(w order.PlannedCapacityWindow, from, until time.Time) bool {
	for sec := -5; sec < 100; sec++ {
		at := propAt(sec)
		if !at.Before(w.Start) && at.Before(w.End) && !at.Before(from) && at.Before(until) {
			return true
		}
	}
	return false
}

// TestPropSetPromiseGroupsProjectsTheLatestCutoff: PromiseDate() is the LATEST group
// cutoff (ADR 0014 §3), and the aggregate stores its own copy of the groups.
func TestPropSetPromiseGroupsProjectsTheLatestCutoff(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		secs := rapid.SliceOfN(rapid.IntRange(0, 500), 1, 5).Draw(t, "cutoffs")
		groups := make([]order.PromiseGroup, len(secs))
		latest := 0
		for i, s := range secs {
			groups[i] = order.PromiseGroup{LineNos: []int{i + 1}, Promise: order.Promise{CutoffAt: propAt(s), Basis: order.BasisLeadTime}}
			latest = max(latest, s)
		}
		l, err := order.NewOrderLine(1, "S", 1, "", false)
		if err != nil {
			t.Fatalf("NewOrderLine: %v", err)
		}
		o, err := order.New("o", []*order.OrderLine{l}, true)
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		o.SetPromiseGroups(groups)
		groups[0].LineNos[0] = 99 // the caller's slice must not alias the aggregate
		if d := o.PromiseDate(); d == nil || !d.Equal(propAt(latest)) {
			t.Fatalf("PromiseDate = %v, want the latest cutoff %v", d, propAt(latest))
		}
		if got := o.PromiseGroups(); len(got) != len(secs) || got[0].LineNos[0] != 1 {
			t.Fatalf("PromiseGroups = %+v: not a defensive copy", got)
		}
	})
}
