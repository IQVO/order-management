package order_test

import (
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/order-management/internal/domain/order"
	"github.com/claudioed/order-management/internal/domain/shared"
)

// propLine is the model of one order line: what the test EXPECTS the aggregate
// to hold, kept independently of the aggregate's own fields.
type propLine struct {
	status order.LineStatus
	resv   string // "" = no reservation id
	allocs []shared.LineAllocation
}

// propAllowedEdges is the line lifecycle drawn from the ADR/doc diagram, not from
// the code: Pending->Allocated|Backordered|Cancelled, Backordered->Allocated|Cancelled,
// Allocated->Released|Backordered|Cancelled, Released->Shipped. Shipped and Cancelled
// are terminal.
var propAllowedEdges = map[order.LineStatus][]order.LineStatus{
	order.LinePending:     {order.LineAllocated, order.LineBackordered, order.LineCancelled},
	order.LineBackordered: {order.LineAllocated, order.LineCancelled},
	order.LineAllocated:   {order.LineReleased, order.LineBackordered, order.LineCancelled},
	order.LineReleased:    {order.LineShipped},
	order.LineShipped:     nil,
	order.LineCancelled:   nil,
}

// orderHarness drives one Order against the model, one method per action.
type orderHarness struct {
	t            *rapid.T
	o            *order.Order
	allowPartial bool
	lines        []propLine
	site         string // "" = none assigned
	resvSeq      int
	prev         []order.LineStatus
}

func newOrderHarness(t *rapid.T) *orderHarness {
	n := rapid.IntRange(1, 4).Draw(t, "lines")
	partial := rapid.Bool().Draw(t, "allowPartial")
	built := make([]*order.OrderLine, n)
	for i := range built {
		l, err := order.NewOrderLine(0, shared.SKU(fmt.Sprintf("SKU-%d", i)), rapid.IntRange(1, 5).Draw(t, "qty"), "", rapid.Bool().Draw(t, "gift"))
		if err != nil {
			t.Fatalf("NewOrderLine: %v", err)
		}
		built[i] = l
	}
	o, err := order.New("ord-prop", built, partial)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	h := &orderHarness{t: t, o: o, allowPartial: partial, lines: make([]propLine, n)}
	for i := range h.lines {
		h.lines[i].status = order.LinePending
	}
	return h
}

// pick draws a line number, including the two out-of-range ones (0 and n+1).
func (h *orderHarness) pick() int {
	return rapid.IntRange(0, len(h.lines)+1).Draw(h.t, "lineNo")
}

func (h *orderHarness) at(lineNo int) *propLine {
	if lineNo < 1 || lineNo > len(h.lines) {
		return nil
	}
	return &h.lines[lineNo-1]
}

func (h *orderHarness) nextResv() string {
	h.resvSeq++
	return fmt.Sprintf("res-%d", h.resvSeq)
}

// expect compares an action's error with the model's verdict.
func (h *orderHarness) expect(action string, got, want error) {
	if !errors.Is(got, want) {
		h.t.Fatalf("%s: err = %v, want %v", action, got, want)
	}
}

// guard resolves the common "no such line" outcome; it returns the model line and
// whether the caller should go on to check the line's own transition.
func (h *orderHarness) guard(action string, lineNo int, got error) (*propLine, bool) {
	l := h.at(lineNo)
	if l == nil {
		h.expect(action, got, order.ErrLineNotFound)
		return nil, false
	}
	return l, true
}

func (h *orderHarness) allocate() {
	no, id := h.pick(), h.nextResv()
	err := h.o.Allocate(no, id)
	l, ok := h.guard("Allocate", no, err)
	if !ok {
		return
	}
	switch l.status {
	case order.LinePending:
		h.expect("Allocate", err, nil)
		l.status, l.resv = order.LineAllocated, id
	case order.LineAllocated:
		h.expect("Allocate", err, order.ErrLineAlreadyAllocated)
	default:
		h.expect("Allocate", err, order.ErrLineNotPending)
	}
}

func (h *orderHarness) retryAllocate() {
	no, id := h.pick(), h.nextResv()
	err := h.o.RetryAllocate(no, id)
	l, ok := h.guard("RetryAllocate", no, err)
	if !ok {
		return
	}
	if l.status != order.LineBackordered {
		h.expect("RetryAllocate", err, order.ErrLineNotBackordered)
		return
	}
	h.expect("RetryAllocate", err, nil)
	l.status, l.resv = order.LineAllocated, id
}

func (h *orderHarness) markBackordered() {
	no := h.pick()
	err := h.o.MarkBackordered(no)
	l, ok := h.guard("MarkBackordered", no, err)
	if !ok {
		return
	}
	switch l.status {
	case order.LinePending, order.LineBackordered:
		h.expect("MarkBackordered", err, nil)
		l.status = order.LineBackordered
	case order.LineAllocated:
		h.expect("MarkBackordered", err, order.ErrLineAlreadyAllocated)
	default:
		h.expect("MarkBackordered", err, order.ErrLineNotPending)
	}
}

func (h *orderHarness) loseReservation() {
	no := h.pick()
	err := h.o.LoseReservation(no)
	l, ok := h.guard("LoseReservation", no, err)
	if !ok {
		return
	}
	if l.status != order.LineAllocated {
		h.expect("LoseReservation", err, order.ErrLineNotAllocated)
		return
	}
	h.expect("LoseReservation", err, nil)
	l.status, l.resv, l.allocs = order.LineBackordered, "", nil
}

func (h *orderHarness) reconfirm() {
	no, id := h.pick(), h.nextResv()
	err := h.o.ReconfirmReservation(no, id)
	l, ok := h.guard("ReconfirmReservation", no, err)
	if !ok {
		return
	}
	if l.status != order.LineAllocated {
		h.expect("ReconfirmReservation", err, order.ErrLineNotAllocated)
		return
	}
	h.expect("ReconfirmReservation", err, nil)
	l.resv = id
}

func (h *orderHarness) recordAllocations() {
	no := h.pick()
	draws := rapid.SliceOfN(rapid.Custom(func(t *rapid.T) shared.LineAllocation {
		return shared.LineAllocation{
			BinID:       rapid.StringMatching(`BIN-[0-9]{1,2}`).Draw(t, "bin"),
			ContainerID: rapid.SampledFrom([]string{"", "TOTE-1", "TOTE-2"}).Draw(t, "container"),
			Quantity:    rapid.IntRange(1, 9).Draw(t, "q"),
		}
	}), 0, 3).Draw(h.t, "draws")
	err := h.o.RecordAllocations(no, draws)
	l, ok := h.guard("RecordAllocations", no, err)
	if !ok {
		return
	}
	if l.status != order.LineAllocated {
		h.expect("RecordAllocations", err, order.ErrLineNotAllocated)
		return
	}
	h.expect("RecordAllocations", err, nil)
	l.allocs = slices.Clone(draws)
	if len(draws) > 0 {
		draws[0].Quantity += 1000 // the aggregate must have copied the slice
	}
}

func (h *orderHarness) release() {
	no := h.pick()
	err := h.o.Release(no)
	l, ok := h.guard("Release", no, err)
	if !ok {
		return
	}
	if l.status != order.LineAllocated {
		h.expect("Release", err, order.ErrLineNotAllocated)
		return
	}
	h.expect("Release", err, nil)
	l.status = order.LineReleased
}

func (h *orderHarness) ship() {
	no := h.pick()
	moved, err := h.o.Ship(no)
	l, ok := h.guard("Ship", no, err)
	if !ok {
		return
	}
	switch l.status {
	case order.LineReleased:
		h.expect("Ship", err, nil)
		if !moved {
			h.t.Fatalf("Ship moved a Released line but reported moved=false")
		}
		l.status = order.LineShipped
	case order.LineShipped:
		h.expect("Ship", err, nil)
		if moved {
			h.t.Fatalf("Ship of an already Shipped line reported moved=true (not idempotent)")
		}
	default:
		h.expect("Ship", err, order.ErrLineNotReleased)
		if moved {
			h.t.Fatalf("a rejected Ship reported moved=true")
		}
	}
}

func (h *orderHarness) shipAll() {
	moved, err := h.o.ShipAll()
	var want []int
	shippable := false
	for i, l := range h.lines {
		if l.status == order.LineReleased || l.status == order.LineShipped {
			shippable = true
		}
		if l.status == order.LineReleased {
			want = append(want, i+1)
		}
	}
	if !shippable {
		h.expect("ShipAll", err, order.ErrOrderNotShippable)
		return
	}
	h.expect("ShipAll", err, nil)
	if !slices.Equal(moved, want) {
		h.t.Fatalf("ShipAll moved %v, want %v", moved, want)
	}
	for _, no := range want {
		h.lines[no-1].status = order.LineShipped
	}
}

func (h *orderHarness) cancel() {
	pastRelease := slices.ContainsFunc(h.lines, func(l propLine) bool {
		return l.status == order.LineReleased || l.status == order.LineShipped
	})
	if got := h.o.EnsureCancellable(); pastRelease != errors.Is(got, order.ErrOrderAlreadyReleased) || (!pastRelease && got != nil) {
		h.t.Fatalf("EnsureCancellable = %v, pastRelease=%v", got, pastRelease)
	}
	err := h.o.Cancel()
	if pastRelease {
		h.expect("Cancel", err, order.ErrOrderAlreadyReleased) // BR6; check() proves nothing moved
		return
	}
	h.expect("Cancel", err, nil)
	for i := range h.lines {
		h.lines[i].status = order.LineCancelled
	}
}

func (h *orderHarness) ensureReleasable() {
	want := error(nil)
	if !h.allowPartial {
		for _, l := range h.lines {
			if l.status != order.LineAllocated && l.status != order.LineReleased {
				want = order.ErrShipCompleteBlocked
			}
		}
	}
	h.expect("EnsureReleasable", h.o.EnsureReleasable(), want)
}

func (h *orderHarness) assignSite() {
	id := rapid.StringMatching(`[A-Z0-9]{1,6}`).Draw(h.t, "site")
	err := h.o.AssignFulfillmentSite(shared.FulfillmentSiteID(id))
	if h.site != "" {
		h.expect("AssignFulfillmentSite", err, order.ErrFulfillmentSiteAlreadyAssigned)
		return
	}
	h.expect("AssignFulfillmentSite", err, nil)
	h.site = id
}

// wantStatus derives the order status from the model with set predicates, written
// from the Status doc comment's precedence list.
func (h *orderHarness) wantStatus() order.Status {
	count := map[order.LineStatus]int{}
	for _, l := range h.lines {
		count[l.status]++
	}
	n := len(h.lines)
	rules := []struct {
		hit  bool
		want order.Status
	}{
		{count[order.LineCancelled] == n, order.StatusCancelled},
		{count[order.LineShipped] == n, order.StatusShipped},
		{count[order.LineShipped] > 0, order.StatusPartiallyShipped},
		{count[order.LineReleased] == n, order.StatusReleased},
		{count[order.LineReleased] > 0, order.StatusPartiallyReleased},
		{count[order.LineBackordered] > 0 && h.allowPartial && count[order.LineAllocated] > 0, order.StatusPartiallyAllocated},
		{count[order.LineBackordered] > 0, order.StatusBackordered},
		{count[order.LineAllocated] == n, order.StatusAllocated},
		{count[order.LineAllocated] > 0, order.StatusPartiallyAllocated},
	}
	for _, r := range rules {
		if r.hit {
			return r.want
		}
	}
	return order.StatusReceived
}

// checkLine compares one aggregate line with its model and the allowed lifecycle edges.
func (h *orderHarness) checkLine(i int, l *order.OrderLine) {
	m := h.lines[i]
	if l.LineNo() != i+1 || l.Status() != m.status {
		h.t.Fatalf("line %d = (no %d, %s), model %s", i+1, l.LineNo(), l.Status(), m.status)
	}
	got := ""
	if r := l.ReservationID(); r != nil {
		got = *r
	}
	if got != m.resv {
		h.t.Fatalf("line %d reservation = %q, model %q", i+1, got, m.resv)
	}
	if a := l.Allocations(); len(a) != len(m.allocs) || (len(a) > 0 && !slices.Equal(a, m.allocs)) {
		h.t.Fatalf("line %d allocations = %v, model %v", i+1, a, m.allocs)
	}
	if h.prev[i] != m.status && !slices.Contains(propAllowedEdges[h.prev[i]], m.status) {
		h.t.Fatalf("line %d took the illegal edge %s -> %s", i+1, h.prev[i], m.status)
	}
	h.prev[i] = m.status
}

// checkDerived compares everything the aggregate derives from its lines.
func (h *orderHarness) checkDerived() {
	var wantIDs []string
	counts := map[order.LineStatus]int{}
	for _, l := range h.lines {
		counts[l.status]++
		if l.status == order.LineAllocated {
			wantIDs = append(wantIDs, l.resv)
		}
	}
	if got := h.o.Status(); got != h.wantStatus() {
		h.t.Fatalf("Status = %s, want %s (lines %v)", got, h.wantStatus(), h.prev)
	}
	if got := h.o.AllocatedReservationIDs(); !slices.Equal(got, wantIDs) {
		h.t.Fatalf("AllocatedReservationIDs = %v, want %v", got, wantIDs)
	}
	for _, s := range []order.LineStatus{order.LinePending, order.LineAllocated, order.LineBackordered, order.LineReleased, order.LineShipped, order.LineCancelled} {
		if got := len(h.o.LinesWithStatus(s)); got != counts[s] {
			h.t.Fatalf("LinesWithStatus(%s) = %d, want %d", s, got, counts[s])
		}
	}
}

// check runs after every action: aggregate == model, only lifecycle edges taken,
// derived status, reservation bookkeeping, immutable identity and site.
func (h *orderHarness) check() {
	lines := h.o.Lines()
	if len(lines) != len(h.lines) {
		h.t.Fatalf("line count changed: %d, want %d", len(lines), len(h.lines))
	}
	for i, l := range lines {
		h.checkLine(i, l)
	}
	h.checkDerived()
	if h.o.ID() != "ord-prop" || h.o.AllowPartialShipment() != h.allowPartial || h.o.Version() != 1 {
		h.t.Fatalf("identity drifted: id=%s partial=%v version=%d", h.o.ID(), h.o.AllowPartialShipment(), h.o.Version())
	}
	if s := h.o.FulfillmentSiteID(); (s == nil) != (h.site == "") || (s != nil && string(*s) != h.site) {
		h.t.Fatalf("fulfillment site = %v, model %q (immutable once set)", s, h.site)
	}
}

// TestPropOrderLifecycleMatchesTheModel drives random sequences of every Order
// operation (including out-of-range line numbers) against an independent model of
// the line lifecycle and compares errors, line states, reservation ids, recorded
// allocations, the derived order status and the ship-complete / cancel guards after
// every step.
func TestPropOrderLifecycleMatchesTheModel(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		h := newOrderHarness(t)
		h.prev = make([]order.LineStatus, len(h.lines))
		for i := range h.prev {
			h.prev[i] = order.LinePending
		}
		t.Repeat(map[string]func(*rapid.T){
			"allocate":         func(*rapid.T) { h.allocate() },
			"retryAllocate":    func(*rapid.T) { h.retryAllocate() },
			"markBackordered":  func(*rapid.T) { h.markBackordered() },
			"loseReservation":  func(*rapid.T) { h.loseReservation() },
			"reconfirm":        func(*rapid.T) { h.reconfirm() },
			"recordAllocation": func(*rapid.T) { h.recordAllocations() },
			"release":          func(*rapid.T) { h.release() },
			"ship":             func(*rapid.T) { h.ship() },
			"shipAll":          func(*rapid.T) { h.shipAll() },
			"cancel":           func(*rapid.T) { h.cancel() },
			"ensureReleasable": func(*rapid.T) { h.ensureReleasable() },
			"assignSite":       func(*rapid.T) { h.assignSite() },
			"":                 func(*rapid.T) { h.check() },
		})
	})
}

func drawCallerLines(t *rapid.T) []*order.OrderLine {
	in := make([]*order.OrderLine, rapid.IntRange(1, 6).Draw(t, "n"))
	for i := range in {
		l, err := order.NewOrderLine(rapid.IntRange(-3, 50).Draw(t, "claimedNo"), "SKU", rapid.IntRange(1, 4).Draw(t, "qty"), "", false)
		if err != nil {
			t.Fatalf("NewOrderLine: %v", err)
		}
		in[i] = l
	}
	return in
}

func checkOwnedLines(t *rapid.T, o *order.Order, in []*order.OrderLine, claimed []int) {
	for i, l := range o.Lines() {
		if l.LineNo() != i+1 {
			t.Fatalf("line %d numbered %d", i+1, l.LineNo())
		}
		if in[i].LineNo() != claimed[i] {
			t.Fatalf("New wrote line number %d through to the caller's line %d", in[i].LineNo(), i)
		}
		if l == in[i] {
			t.Fatalf("line %d aliases the caller's entity", i+1)
		}
	}
}

// TestPropNewOrderNumbersItsOwnCopyOfTheLines: New numbers lines 1..n by position on
// its own copies and never writes through to the caller's lines; the derived
// fulfilment class follows line count and quantity.
func TestPropNewOrderNumbersItsOwnCopyOfTheLines(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		in := drawCallerLines(t)
		claimed := make([]int, len(in))
		for i, l := range in {
			claimed[i] = l.LineNo()
		}
		o, err := order.New("o", in, false)
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		checkOwnedLines(t, o, in, claimed)
		want := order.ClassMultiLineMulti
		if len(in) == 1 && in[0].Quantity() == 1 {
			want = order.ClassSingle
		} else if len(in) == 1 {
			want = order.ClassSameSKUMulti
		}
		if got := o.FulfillmentClass(); got != want {
			t.Fatalf("FulfillmentClass = %s, want %s", got, want)
		}
	})
}

func drawLeadPolicy(t *rapid.T, paths []shared.PathId) (order.LeadTimePolicy, time.Duration, map[shared.PathId]time.Duration) {
	dur := func(label string) time.Duration {
		return time.Duration(rapid.Int64Range(-5, 48).Draw(t, label)) * time.Hour
	}
	def := dur("default")
	per := map[shared.PathId]time.Duration{}
	for _, p := range paths {
		if rapid.Bool().Draw(t, "override "+string(p)) {
			per[p] = dur("lead " + string(p))
		}
	}
	return order.NewLeadTimePolicy(def, per), def, per
}

func drawLeadLines(t *rapid.T, paths []shared.PathId) []*order.OrderLine {
	statuses := []order.LineStatus{order.LinePending, order.LineAllocated, order.LineBackordered, order.LineReleased, order.LineShipped, order.LineCancelled}
	lines := make([]*order.OrderLine, rapid.IntRange(1, 5).Draw(t, "n"))
	for i := range lines {
		resv := "r"
		lines[i] = order.RehydrateOrderLine(i+1, "SKU", 1, rapid.SampledFrom(paths).Draw(t, "path"), false, rapid.SampledFrom(statuses).Draw(t, "status"), &resv)
	}
	return lines
}

// TestPropLeadTimePromiseDate: the order promise is now + the slowest lead time among
// Allocated/Released lines (per-path overrides win, non-positive overrides are
// ignored), and there is no promise when no line is allocated or released.
func TestPropLeadTimePromiseDate(t *testing.T) {
	paths := []shared.PathId{"pick", "singles", "bulk"}
	rapid.Check(t, func(t *rapid.T) {
		policy, def, per := drawLeadPolicy(t, paths)
		lines := drawLeadLines(t, paths)
		o := order.Rehydrate(order.OrderSnapshot{ID: "o", Lines: lines})
		now := time.Date(2026, 10, 1, 9, 0, 0, 0, time.UTC)

		effective := func(p shared.PathId) time.Duration {
			if d, ok := per[p]; ok && d > 0 {
				return d
			}
			if def > 0 {
				return def
			}
			return order.DefaultLeadTime
		}
		var want time.Duration
		found := false
		for _, l := range lines {
			if l.Status() == order.LineAllocated || l.Status() == order.LineReleased {
				found = true
				want = max(want, effective(l.PathID()))
			}
		}
		got, ok := policy.PromiseDate(now, o)
		if ok != found {
			t.Fatalf("ok = %v, want %v", ok, found)
		}
		if found && (!got.Equal(now.Add(want)) || !got.After(now)) {
			t.Fatalf("promise = %v, want now+%v (strictly after now)", got, want)
		}
	})
}
