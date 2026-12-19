package order_test

import (
	"slices"
	"sort"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/order-management/internal/domain/order"
)

// This file completes the Order model test of order_prop_test.go: the intake and
// promise commands (Hold, SetRequiredShipBy, SetVersion, SetPromise,
// SetPromiseGroups), the Rehydrate round trip in the invariant, and the generator
// coverage the fleet standard asks for (every action ran, every non-initial line
// and order status was reached).

// propPromise is the model of the legacy promise summary (promiseDate /
// promiseCptId / promiseBasis).
type propPromise struct {
	date  *time.Time
	cpt   *string
	basis *order.PromiseBasis
}

// orderCoverage counts what the generators reached across a whole rapid run.
type orderCoverage struct {
	actions  map[string]int
	lines    map[order.LineStatus]int
	statuses map[order.Status]int
}

func newOrderCoverage() *orderCoverage {
	return &orderCoverage{actions: map[string]int{}, lines: map[order.LineStatus]int{}, statuses: map[order.Status]int{}}
}

func (c *orderCoverage) action(name string) {
	if c != nil {
		c.actions[name]++
	}
}

func (c *orderCoverage) observe(o *order.Order) {
	if c == nil {
		return
	}
	c.statuses[o.Status()]++
	for _, l := range o.Lines() {
		c.lines[l.Status()]++
	}
}

var propPromiseEpoch = time.Date(2026, 11, 2, 6, 0, 0, 0, time.UTC)

func (h *orderHarness) drawPromise(label string) order.Promise {
	return order.Promise{
		CptId:    rapid.SampledFrom([]string{"", "sp1-1800", "sp2-2200"}).Draw(h.t, label+" cpt"),
		CutoffAt: propPromiseEpoch.Add(time.Duration(rapid.IntRange(0, 6).Draw(h.t, label+" cutoff")) * time.Hour),
		Basis:    rapid.SampledFrom([]order.PromiseBasis{order.BasisCapability, order.BasisLeadTime, order.BasisNetwork}).Draw(h.t, label+" basis"),
	}
}

// summaryOf is what the model expects the legacy fields to say about p.
func summaryOf(p order.Promise) propPromise {
	d, b := p.CutoffAt, p.Basis
	out := propPromise{date: &d, basis: &b}
	if p.CptId != "" {
		c := p.CptId
		out.cpt = &c
	}
	return out
}

func (h *orderHarness) hold() {
	h.o.Hold()
	h.held = true
}

func (h *orderHarness) setRequiredShipBy() {
	at := propPromiseEpoch.Add(time.Duration(rapid.IntRange(-3, 3).Draw(h.t, "shipBy")) * time.Hour)
	h.o.SetRequiredShipBy(at)
	h.shipBy = &at
}

func (h *orderHarness) setVersion() {
	v := rapid.IntRange(1, 1000).Draw(h.t, "version")
	h.o.SetVersion(v)
	h.version = v
}

func (h *orderHarness) setPromise() {
	p := h.drawPromise("promise")
	h.o.SetPromise(p)
	h.promise = summaryOf(p) // groups are deliberately left alone by SetPromise
}

// setPromiseGroups: the groups are stored as given, and the summary describes the
// group with the LATEST cutoff (the first such group on a tie); no group leaves
// the summary as it was.
func (h *orderHarness) setPromiseGroups() {
	n := rapid.IntRange(0, 3).Draw(h.t, "groups")
	groups := make([]order.PromiseGroup, n)
	for i := range groups {
		groups[i] = order.PromiseGroup{
			LineNos: rapid.SliceOfN(rapid.IntRange(1, len(h.lines)), 0, len(h.lines)).Draw(h.t, "lineNos"),
			Promise: h.drawPromise("group"),
		}
	}
	h.o.SetPromiseGroups(groups)
	h.groups = cloneGroups(groups)
	if n > 0 {
		idx := make([]int, n)
		for i := range idx {
			idx[i] = i
		}
		sort.SliceStable(idx, func(a, b int) bool {
			return groups[idx[a]].Promise.CutoffAt.After(groups[idx[b]].Promise.CutoffAt)
		})
		h.promise = summaryOf(groups[idx[0]].Promise)
	}
	for i := range groups { // the aggregate must have copied the caller's slices
		groups[i].Promise.CptId = "mutated"
		if len(groups[i].LineNos) > 0 {
			groups[i].LineNos[0] = -1
		}
	}
}

func cloneGroups(in []order.PromiseGroup) []order.PromiseGroup {
	out := make([]order.PromiseGroup, len(in))
	for i, g := range in {
		out[i] = order.PromiseGroup{LineNos: slices.Clone(g.LineNos), Promise: g.Promise}
	}
	return out
}

func sameTimePtr(a, b *time.Time) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.Equal(*b)
}

func samePtr[T comparable](a, b *T) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

func sameGroups(a, b []order.PromiseGroup) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Promise != b[i].Promise || !slices.Equal(a[i].LineNos, b[i].LineNos) {
			return false
		}
	}
	return true
}

// checkIntakeAndPromise compares the intake attributes and the promise with the model.
func (h *orderHarness) checkIntakeAndPromise() {
	if h.o.ReleaseOnAllocation() == h.held {
		h.t.Fatalf("ReleaseOnAllocation = %v, model held=%v", h.o.ReleaseOnAllocation(), h.held)
	}
	if !sameTimePtr(h.o.RequiredShipBy(), h.shipBy) {
		h.t.Fatalf("RequiredShipBy = %v, model %v", h.o.RequiredShipBy(), h.shipBy)
	}
	if !sameTimePtr(h.o.PromiseDate(), h.promise.date) || !samePtr(h.o.PromiseCptId(), h.promise.cpt) || !samePtr(h.o.PromiseBasis(), h.promise.basis) {
		h.t.Fatalf("promise = (%v, %v, %v), model (%v, %v, %v)", h.o.PromiseDate(), h.o.PromiseCptId(), h.o.PromiseBasis(), h.promise.date, h.promise.cpt, h.promise.basis)
	}
	if got := h.o.PromiseGroups(); !sameGroups(got, h.groups) {
		h.t.Fatalf("PromiseGroups = %v, model %v", got, h.groups)
	}
}

// snapshotOf rebuilds the persisted shape of o from its public read side only, the
// way a repository writes it.
func snapshotOf(o *order.Order) order.OrderSnapshot {
	lines := make([]*order.OrderLine, 0, len(o.Lines()))
	for _, l := range o.Lines() {
		back := order.RehydrateOrderLine(l.LineNo(), l.SKU(), l.Quantity(), l.PathID(), l.GiftWrap(), l.Status(), l.ReservationID())
		back.RestoreAllocations(l.Allocations())
		lines = append(lines, back)
	}
	return order.OrderSnapshot{
		ID: o.ID(), Lines: lines, AllowPartialShipment: o.AllowPartialShipment(),
		PromiseDate: o.PromiseDate(), PromiseCptID: o.PromiseCptId(), PromiseBasis: o.PromiseBasis(),
		PromiseGroups: o.PromiseGroups(), HeldAtIntake: !o.ReleaseOnAllocation(), RequiredShipBy: o.RequiredShipBy(),
		FulfillmentSiteID: o.FulfillmentSiteID(), Version: o.Version(),
	}
}

func sameLine(a, b *order.OrderLine) bool {
	return a.LineNo() == b.LineNo() && a.SKU() == b.SKU() && a.Quantity() == b.Quantity() && a.PathID() == b.PathID() &&
		a.GiftWrap() == b.GiftWrap() && a.Status() == b.Status() && samePtr(a.ReservationID(), b.ReservationID()) &&
		slices.Equal(a.Allocations(), b.Allocations())
}

func sameOrderIdentity(a, b *order.Order) bool {
	return a.Status() == b.Status() && a.ID() == b.ID() && a.Version() == b.Version() &&
		a.AllowPartialShipment() == b.AllowPartialShipment() && a.ReleaseOnAllocation() == b.ReleaseOnAllocation() &&
		a.FulfillmentClass() == b.FulfillmentClass() && samePtr(a.FulfillmentSiteID(), b.FulfillmentSiteID())
}

func sameOrderPromise(a, b *order.Order) bool {
	return sameTimePtr(a.RequiredShipBy(), b.RequiredShipBy()) && sameTimePtr(a.PromiseDate(), b.PromiseDate()) &&
		samePtr(a.PromiseCptId(), b.PromiseCptId()) && samePtr(a.PromiseBasis(), b.PromiseBasis()) &&
		sameGroups(a.PromiseGroups(), b.PromiseGroups())
}

// checkRoundTrip: Rehydrate(snapshot of o) is indistinguishable from o through
// every read method, so no state a command accepts is lost or refused on reload.
func (h *orderHarness) checkRoundTrip() {
	back := order.Rehydrate(snapshotOf(h.o))
	a, b := h.o.Lines(), back.Lines()
	if len(a) != len(b) {
		h.t.Fatalf("round trip changed the line count: %d -> %d", len(a), len(b))
	}
	for i := range a {
		if !sameLine(a[i], b[i]) {
			h.t.Fatalf("round trip changed line %d", i+1)
		}
	}
	if !sameOrderIdentity(back, h.o) || !sameOrderPromise(back, h.o) {
		h.t.Fatalf("Rehydrate(snapshot) differs from the live order (status %s -> %s)", h.o.Status(), back.Status())
	}
}

// orderCommands is the command set of the model: every public command of Order and
// the read-only guards, plus "advance" (below).
func (h *orderHarness) orderCommands() map[string]func() {
	return map[string]func(){
		"allocate": h.allocate, "retryAllocate": h.retryAllocate, "markBackordered": h.markBackordered,
		"loseReservation": h.loseReservation, "reconfirm": h.reconfirm, "recordAllocation": h.recordAllocations,
		"release": h.release, "ship": h.ship, "shipAll": h.shipAll, "cancel": h.cancel,
		"ensureReleasable": h.ensureReleasable, "assignSite": h.assignSite, "hold": h.hold,
		"setRequiredShipBy": h.setRequiredShipBy, "setVersion": h.setVersion, "setPromise": h.setPromise,
		"setPromiseGroups": h.setPromiseGroups, "advance": h.advance,
	}
}

// advance is a generator bias, not a shortcut: it picks a valid line and runs the
// REAL command that moves it one step along the happy path in the model's current
// state (Pending -> allocate, Backordered -> retryAllocate, Allocated -> release,
// Released -> ship), with the same postconditions as when that command is drawn
// directly. Without it, uniform draws over 18 commands with out-of-range line
// numbers rarely ship a whole order.
func (h *orderHarness) advance() {
	no := rapid.IntRange(1, len(h.lines)).Draw(h.t, "advanceLine")
	next := map[order.LineStatus]func(){
		order.LinePending: h.allocate, order.LineBackordered: h.retryAllocate,
		order.LineAllocated: h.release, order.LineReleased: h.ship,
	}[h.lines[no-1].status]
	if next == nil {
		return // Shipped and Cancelled are terminal
	}
	h.forced = no
	next()
}

// orderMenu weights the draw: "advance" five times, every other command once.
func orderMenu(cmds map[string]func()) []string {
	menu := make([]string, 0, len(cmds)+4)
	for name := range cmds {
		menu = append(menu, name)
	}
	sort.Strings(menu)
	return append(menu, "advance", "advance", "advance", "advance")
}

// runOrderModel uses an explicit loop of 5-80 steps rather than t.Repeat so that
// the draw can be weighted towards "advance" (t.Repeat draws uniformly), which is
// what makes Shipped, PartiallyShipped and Released reachable at 100 checks; see
// PBT.md "Model-based coverage".
func runOrderModel(t *rapid.T, cov *orderCoverage) {
	h := newOrderHarness(t)
	h.cov = cov
	h.prev = make([]order.LineStatus, len(h.lines))
	for i := range h.prev {
		h.prev[i] = order.LinePending
	}
	cmds := h.orderCommands()
	menu := orderMenu(cmds)
	h.check()
	for steps := rapid.IntRange(5, 80).Draw(t, "steps"); steps > 0; steps-- {
		name := rapid.SampledFrom(menu).Draw(t, "action")
		h.cov.action(name)
		cmds[name]()
		h.check()
	}
}

// TestPropOrderModelCoverage: the Order model's generators reach every command and
// every non-initial line and order status (a model test that never reaches Shipped
// or Cancelled would pass without testing them).
func TestPropOrderModelCoverage(t *testing.T) {
	cov := newOrderCoverage()
	rapid.Check(t, func(t *rapid.T) { runOrderModel(t, cov) })
	steps := 0
	for _, n := range cov.actions {
		steps += n
	}
	t.Logf("%d commands, line states %v, order statuses %v", steps, cov.lines, cov.statuses)
	h := &orderHarness{}
	for name := range h.orderCommands() {
		if cov.actions[name] == 0 {
			t.Errorf("action %q never ran", name)
		}
	}
	for _, s := range []order.LineStatus{order.LineAllocated, order.LineBackordered, order.LineReleased, order.LineShipped, order.LineCancelled} {
		if cov.lines[s] == 0 {
			t.Errorf("no line ever reached %s", s)
		}
	}
	for _, s := range []order.Status{
		order.StatusAllocated, order.StatusPartiallyAllocated, order.StatusBackordered, order.StatusReleased,
		order.StatusPartiallyReleased, order.StatusShipped, order.StatusPartiallyShipped, order.StatusCancelled,
	} {
		if cov.statuses[s] == 0 {
			t.Errorf("the order never reached %s", s)
		}
	}
}
