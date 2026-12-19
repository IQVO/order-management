package usecases_test

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"testing"

	"pgregory.net/rapid"

	"github.com/claudioed/order-management/internal/adapters/outbound/kafka"
	"github.com/claudioed/order-management/internal/adapters/outbound/memory"
	"github.com/claudioed/order-management/internal/application/ports"
	"github.com/claudioed/order-management/internal/application/usecases"
	"github.com/claudioed/order-management/internal/domain/order"
	"github.com/claudioed/order-management/internal/domain/shared"
)

// The model-based test of the order service: ReceiveOrder, RetryAllocation,
// CancelOrder, ConfirmShipment and GetOrder driven in random order over the
// in-memory repository, a scripted inventory and a recording publisher, and
// checked against an independent model of the stock, the orders, the reservation
// calls and the published events (names, subjects and the CloudEvents 1.0
// envelope of the integration events). ConfirmShipment's CloudEvents id is the
// use-case idempotency key: a replay answers "duplicate" and publishes nothing.

var svcSKUs = []shared.SKU{"SKU-A", "SKU-B", "SKU-C"}

const svcUnknownOrder shared.OrderId = "ord-missing"

// svcLine / svcOrder are the model of one stored order.
type svcLine struct {
	sku    shared.SKU
	status order.LineStatus
	resv   string
}

type svcOrder struct {
	id      shared.OrderId
	partial bool
	lines   []svcLine
}

// svcEvent is what the model expects one published domain event to be.
type svcEvent struct {
	name    string
	orderID shared.OrderId
}

// svcIntegration names the events the integration publisher puts on the
// warehouse.order-management.events topic (the published contract).
var svcIntegration = map[string]bool{"OrderAllocated": true, "OrderPartiallyAllocated": true, "OrderRepromised": true, "SiteSkuDemandChanged": true}

type svcHarness struct {
	t         *rapid.T
	f         *fixture
	processed ports.ShipmentProcessedEvents
	ce        *kafka.Publisher
	cov       *svcCoverage

	outOfStock map[shared.SKU]bool
	orders     []*svcOrder
	resvSeq    int // successful Reserve calls so far (the fake numbers them res-1, res-2, ...)
	reserves   int // every Reserve call
	revoked    []string
	seenEvent  map[string]bool
	want       []svcEvent // events expected from the current action
	published  int        // events already checked
}

type svcCoverage struct {
	actions  map[string]int
	statuses map[order.Status]int
	outcomes map[usecases.ShipmentOrderOutcome]int
}

func newSvcCoverage() *svcCoverage {
	return &svcCoverage{actions: map[string]int{}, statuses: map[order.Status]int{}, outcomes: map[usecases.ShipmentOrderOutcome]int{}}
}

func newSvcHarness(t *rapid.T, cov *svcCoverage) *svcHarness {
	return &svcHarness{
		t: t, f: newFixture(), processed: memory.NewShipmentProcessedEventsRepo(), ce: kafka.NewPublisher(nil), cov: cov,
		outOfStock: map[shared.SKU]bool{}, seenEvent: map[string]bool{},
	}
}

func (h *svcHarness) expectEvent(name string, id shared.OrderId) {
	h.want = append(h.want, svcEvent{name: name, orderID: id})
}

func (h *svcHarness) expectErr(action string, got, want error) {
	if !errors.Is(got, want) {
		h.t.Fatalf("%s: err = %v, want %v", action, got, want)
	}
}

// reserve is the model of one inventory Reserve call: it succeeds exactly when
// the SKU is in stock, and then hands out the next reservation id.
func (h *svcHarness) reserve(sku shared.SKU) (string, bool) {
	h.reserves++
	if h.outOfStock[sku] {
		return "", false
	}
	h.resvSeq++
	return reservationID(h.resvSeq), true
}

// svcStatus is the order status the model expects, from the documented precedence.
func svcStatus(o *svcOrder) order.Status {
	n := map[order.LineStatus]int{}
	for _, l := range o.lines {
		n[l.status]++
	}
	all := len(o.lines)
	switch {
	case n[order.LineCancelled] == all:
		return order.StatusCancelled
	case n[order.LineShipped] == all:
		return order.StatusShipped
	case n[order.LineShipped] > 0:
		return order.StatusPartiallyShipped
	case n[order.LineReleased] == all:
		return order.StatusReleased
	case n[order.LineReleased] > 0:
		return order.StatusPartiallyReleased
	case n[order.LineBackordered] > 0 && o.partial && n[order.LineAllocated] > 0:
		return order.StatusPartiallyAllocated
	case n[order.LineBackordered] > 0:
		return order.StatusBackordered
	case n[order.LineAllocated] == all:
		return order.StatusAllocated
	case n[order.LineAllocated] > 0:
		return order.StatusPartiallyAllocated
	}
	return order.StatusReceived
}

func countStatus(o *svcOrder, s order.LineStatus) int {
	n := 0
	for _, l := range o.lines {
		if l.status == s {
			n++
		}
	}
	return n
}

// releasePass is the model of the release leg: ship-complete orders release only
// once every line is allocated (or released); then every Allocated line is
// released, the outcome event follows the status, and each released line gets
// OrderLineReleased plus OrderReleased when the whole order is out.
func (h *svcHarness) releasePass(o *svcOrder) {
	releasable := o.partial || countStatus(o, order.LineAllocated)+countStatus(o, order.LineReleased) == len(o.lines)
	var released []int
	if releasable {
		for i := range o.lines {
			if o.lines[i].status == order.LineAllocated {
				o.lines[i].status = order.LineReleased
				released = append(released, i)
			}
		}
	}
	switch svcStatus(o) {
	case order.StatusAllocated, order.StatusReleased:
		h.expectEvent("OrderAllocated", o.id)
	case order.StatusPartiallyAllocated, order.StatusPartiallyReleased:
		h.expectEvent("OrderPartiallyAllocated", o.id)
	}
	for range released {
		h.expectEvent("OrderLineReleased", o.id)
	}
	if len(released) > 0 && svcStatus(o) == order.StatusReleased {
		h.expectEvent("OrderReleased", o.id)
	}
}

func (h *svcHarness) toggleStock() {
	sku := rapid.SampledFrom(svcSKUs).Draw(h.t, "sku")
	if h.outOfStock[sku] {
		delete(h.outOfStock, sku)
		delete(h.f.inventory.reserveErrBySKU, sku)
		return
	}
	h.outOfStock[sku] = true
	h.f.inventory.reserveErrBySKU[sku] = ports.ErrInsufficientStock
}

func (h *svcHarness) receive() {
	n := rapid.IntRange(1, 3).Draw(h.t, "lines")
	partial := rapid.Bool().Draw(h.t, "allowPartial")
	invalid := rapid.IntRange(0, 9).Draw(h.t, "invalid") == 0 // an illegal intake: a zero quantity
	in := make([]usecases.NewLine, n)
	for i := range in {
		in[i] = line(rapid.SampledFrom(svcSKUs).Draw(h.t, "sku"), rapid.IntRange(1, 3).Draw(h.t, "qty"), "pick")
	}
	if invalid {
		in[n-1].Quantity = 0
	}
	got, err := h.f.receiveOrder().Execute(context.Background(), in, partial)
	if invalid {
		h.expectErr("ReceiveOrder", err, shared.ErrNonPositiveQuantity)
		return
	}
	h.expectErr("ReceiveOrder", err, nil)
	o := &svcOrder{id: got.ID(), partial: partial, lines: make([]svcLine, n)}
	h.expectEvent("OrderReceived", o.id)
	for i := range in {
		o.lines[i].sku = in[i].SKU
		if id, ok := h.reserve(in[i].SKU); ok {
			o.lines[i].status, o.lines[i].resv = order.LineAllocated, id
			h.expectEvent("OrderLineAllocated", o.id)
		} else {
			o.lines[i].status = order.LineBackordered
			h.expectEvent("OrderLineBackordered", o.id)
		}
	}
	h.releasePass(o)
	h.orders = append(h.orders, o)
	h.compareOrder(o, got)
}

// pickOrder draws a known order, or the unknown id.
func (h *svcHarness) pickOrder() (shared.OrderId, *svcOrder) {
	i := rapid.IntRange(0, len(h.orders)).Draw(h.t, "order")
	if i == len(h.orders) {
		return svcUnknownOrder, nil
	}
	return h.orders[i].id, h.orders[i]
}

func (h *svcHarness) retry() {
	id, o := h.pickOrder()
	got, err := h.f.retryAllocation().Execute(context.Background(), id)
	if o == nil {
		h.expectErr("RetryAllocation", err, usecases.ErrOrderNotFound)
		return
	}
	if countStatus(o, order.LineBackordered) == 0 {
		h.expectErr("RetryAllocation", err, usecases.ErrNoBackorderedLines)
		return
	}
	h.expectErr("RetryAllocation", err, nil)
	retried := map[int]bool{}
	for i := range o.lines {
		if o.lines[i].status != order.LineBackordered {
			continue
		}
		retried[i] = true
		if rid, ok := h.reserve(o.lines[i].sku); ok {
			o.lines[i].status, o.lines[i].resv = order.LineAllocated, rid
			h.expectEvent("OrderLineAllocated", o.id)
		} else {
			h.expectEvent("OrderLineBackordered", o.id)
		}
	}
	lost := 0
	for i := range o.lines { // reservations held from before are re-checked before release
		if retried[i] || o.lines[i].status != order.LineAllocated {
			continue
		}
		if rid, ok := h.reserve(o.lines[i].sku); ok {
			o.lines[i].resv = rid
			continue
		}
		o.lines[i].status, o.lines[i].resv = order.LineBackordered, ""
		lost++
		h.expectEvent("OrderLineBackordered", o.id)
	}
	if lost > 0 && !o.partial {
		return // a ship-complete order that lost a reservation stays Backordered: no release, no outcome event
	}
	h.releasePass(o)
	h.compareOrder(o, got)
}

func (h *svcHarness) cancel() {
	id, o := h.pickOrder()
	got, err := h.f.cancelOrder().Execute(context.Background(), id)
	if o == nil {
		h.expectErr("CancelOrder", err, usecases.ErrOrderNotFound)
		return
	}
	if countStatus(o, order.LineReleased)+countStatus(o, order.LineShipped) > 0 {
		h.expectErr("CancelOrder", err, order.ErrOrderAlreadyReleased)
		return
	}
	h.expectErr("CancelOrder", err, nil)
	for i := range o.lines {
		if o.lines[i].status == order.LineAllocated {
			h.revoked = append(h.revoked, o.lines[i].resv)
		}
		o.lines[i].status = order.LineCancelled
	}
	h.expectEvent("OrderCancelled", o.id)
	h.compareOrder(o, got)
}

func (h *svcHarness) drawShipment() usecases.ConfirmShipmentRequest {
	ids := rapid.SliceOfN(rapid.IntRange(0, len(h.orders)), 0, 3).Draw(h.t, "shipOrders")
	req := usecases.ConfirmShipmentRequest{
		EventID: rapid.SampledFrom([]string{"", "ev-1", "ev-2", "ev-3", "ev-4"}).Draw(h.t, "eventID"),
		LoadID:  "load-1",
	}
	for _, i := range ids {
		if i == len(h.orders) {
			req.OrderIDs = append(req.OrderIDs, svcUnknownOrder)
		} else {
			req.OrderIDs = append(req.OrderIDs, h.orders[i].id)
		}
	}
	return req
}

func (h *svcHarness) byID(id shared.OrderId) *svcOrder {
	for _, o := range h.orders {
		if o.id == id {
			return o
		}
	}
	return nil
}

// shipOne is the model of one order named by a new shipment confirmation.
func (h *svcHarness) shipOne(o *svcOrder) usecases.ShipmentOrderOutcome {
	if o == nil {
		return usecases.ShipmentOrderIgnoredUnknownOrder
	}
	if countStatus(o, order.LineReleased)+countStatus(o, order.LineShipped) == 0 {
		return usecases.ShipmentOrderIgnoredNotShippable
	}
	if countStatus(o, order.LineReleased) == 0 {
		return usecases.ShipmentOrderNoChange
	}
	for i := range o.lines {
		if o.lines[i].status == order.LineReleased {
			o.lines[i].status = order.LineShipped
			h.expectEvent("OrderLineShipped", o.id)
		}
	}
	if svcStatus(o) == order.StatusShipped {
		h.expectEvent("OrderShipped", o.id)
	} else {
		h.expectEvent("OrderPartiallyShipped", o.id)
	}
	return usecases.ShipmentOrderShipped
}

func (h *svcHarness) confirmShipment() {
	req := h.drawShipment()
	uc := &usecases.ConfirmShipment{Orders: h.f.orders, Events: h.f.events, Clock: h.f.clock, Processed: h.processed}
	got, err := uc.Execute(context.Background(), req)
	if req.EventID == "" {
		h.expectErr("ConfirmShipment", err, usecases.ErrInvalidShipmentConfirmation)
		return
	}
	h.expectErr("ConfirmShipment", err, nil)
	want := map[shared.OrderId]usecases.ShipmentOrderOutcome{}
	switch {
	case len(req.OrderIDs) == 0:
		want[""] = usecases.ShipmentOrderIgnoredNoOrders // and the id is not consumed
	case h.seenEvent[req.EventID]:
		for _, id := range req.OrderIDs {
			want[id] = usecases.ShipmentOrderDuplicate // replay of the idempotency key: nothing happens
		}
	default:
		h.seenEvent[req.EventID] = true
		for _, id := range req.OrderIDs {
			want[id] = h.shipOne(h.byID(id))
		}
	}
	if !reflect.DeepEqual(got, want) {
		h.t.Fatalf("ConfirmShipment(%s, %v) = %v, want %v", req.EventID, req.OrderIDs, got, want)
	}
	if h.cov != nil {
		for _, oc := range got {
			h.cov.outcomes[oc]++
		}
	}
}

func (h *svcHarness) get() {
	id, o := h.pickOrder()
	got, err := h.f.getOrder().Execute(context.Background(), id)
	if o == nil {
		h.expectErr("GetOrder", err, usecases.ErrOrderNotFound)
		return
	}
	h.expectErr("GetOrder", err, nil)
	h.compareOrder(o, got)
}

// compareOrder: the aggregate (returned or stored) matches the model line by line.
func (h *svcHarness) compareOrder(m *svcOrder, got *order.Order) {
	lines := got.Lines()
	if got.ID() != m.id || len(lines) != len(m.lines) {
		h.t.Fatalf("order %s: got %s with %d lines, model %d", m.id, got.ID(), len(lines), len(m.lines))
	}
	for i, l := range lines {
		resv := ""
		if r := l.ReservationID(); r != nil && l.Status() == order.LineAllocated {
			resv = *r
		}
		wantResv := ""
		if m.lines[i].status == order.LineAllocated {
			wantResv = m.lines[i].resv
		}
		if l.Status() != m.lines[i].status || resv != wantResv {
			h.t.Fatalf("order %s line %d = (%s, %q), model (%s, %q)", m.id, i+1, l.Status(), resv, m.lines[i].status, wantResv)
		}
	}
	if got.Status() != svcStatus(m) {
		h.t.Fatalf("order %s status = %s, model %s", m.id, got.Status(), svcStatus(m))
	}
}

// eventOrderID reads the subject order id of any domain event.
func eventOrderID(e shared.DomainEvent) shared.OrderId {
	v := reflect.ValueOf(e)
	for _, name := range []string{"OrderID", "SourceOrderID"} {
		if f := v.FieldByName(name); f.IsValid() {
			return shared.OrderId(f.String())
		}
	}
	return ""
}

// checkCloudEvent: an integration event goes out as a CloudEvents 1.0 envelope
// whose type is com.warehouse.wes.order-management.order.<EventName> and whose
// subject (and Kafka key) is the order id; any other event is not on that topic.
func (h *svcHarness) checkCloudEvent(e shared.DomainEvent, want svcEvent) {
	enc, ok, err := h.ce.Encode(context.Background(), e)
	if err != nil || ok != svcIntegration[want.name] {
		h.t.Fatalf("Encode(%s) = ok %v err %v, want ok %v", want.name, ok, err, svcIntegration[want.name])
	}
	if !ok {
		return
	}
	var env struct {
		SpecVersion string `json:"specversion"`
		Type        string `json:"type"`
		Subject     string `json:"subject"`
		ID          string `json:"id"`
	}
	if err := json.Unmarshal(enc.Value, &env); err != nil {
		h.t.Fatalf("%s: envelope is not JSON: %v", want.name, err)
	}
	if env.SpecVersion != "1.0" || env.Type != "com.warehouse.wes.order-management.order."+want.name ||
		env.Subject != string(want.orderID) || env.ID == "" || string(enc.Key) != string(want.orderID) {
		h.t.Fatalf("%s envelope = %+v key %q, want type ...order.%s subject %s", want.name, env, enc.Key, want.name, want.orderID)
	}
}

// check runs after every action: the events published by the action are exactly
// the expected ones, every model order is what the repository holds, and the
// inventory saw exactly the predicted reserve and revoke calls.
func (h *svcHarness) check() {
	h.f.events.mu.Lock()
	events := slices.Clone(h.f.events.events[h.published:])
	h.f.events.mu.Unlock()
	if len(events) != len(h.want) {
		names := make([]string, len(events))
		for i, e := range events {
			names[i] = e.EventName()
		}
		h.t.Fatalf("published %v, want %v", names, h.want)
	}
	for i, e := range events {
		if e.EventName() != h.want[i].name || eventOrderID(e) != h.want[i].orderID {
			h.t.Fatalf("event %d = %s(%s), want %s(%s)", i, e.EventName(), eventOrderID(e), h.want[i].name, h.want[i].orderID)
		}
		h.checkCloudEvent(e, h.want[i])
	}
	h.published += len(events)
	h.want = nil
	for _, m := range h.orders {
		stored, err := h.f.orders.FindByID(context.Background(), m.id)
		if err != nil || stored == nil {
			h.t.Fatalf("order %s missing from the repository: %v", m.id, err)
		}
		h.compareOrder(m, stored)
		if h.cov != nil {
			h.cov.statuses[stored.Status()]++
		}
	}
	h.f.inventory.mu.Lock()
	reserves, revokes := len(h.f.inventory.reserveCalls), slices.Clone(h.f.inventory.revokeCalls)
	h.f.inventory.mu.Unlock()
	if reserves != h.reserves || !slices.Equal(revokes, h.revoked) {
		h.t.Fatalf("inventory saw %d reserves / revokes %v, model %d / %v", reserves, revokes, h.reserves, h.revoked)
	}
}

func (h *svcHarness) actions() map[string]func(*rapid.T) {
	cmds := map[string]func(){
		"toggleStock": h.toggleStock, "receive": h.receive, "retry": h.retry, "cancel": h.cancel,
		"confirmShipment": h.confirmShipment, "get": h.get,
	}
	out := make(map[string]func(*rapid.T), len(cmds)+1)
	for name, fn := range cmds {
		out[name] = func(*rapid.T) {
			if h.cov != nil {
				h.cov.actions[name]++
			}
			fn()
		}
	}
	out[""] = func(*rapid.T) { h.check() }
	return out
}

func runSvcModel(t *rapid.T, cov *svcCoverage) {
	t.Repeat(newSvcHarness(t, cov).actions())
}

// TestPropOrderServiceMatchesTheModel: any interleaving of intake, retry, cancel,
// shipment confirmation (with replayed event ids) and reads, under stock that comes
// and goes, leaves the repository, the inventory calls and the published events
// (names, subjects, CloudEvents type/subject/count) exactly as the model predicts.
func TestPropOrderServiceMatchesTheModel(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) { runSvcModel(t, nil) })
}

// TestPropOrderServiceModelCoverage: the generators run every use case and reach
// every order status reachable without a hold and every shipment outcome, including the
// duplicate (replayed idempotency key).
func TestPropOrderServiceModelCoverage(t *testing.T) {
	cov := newSvcCoverage()
	rapid.Check(t, func(t *rapid.T) { runSvcModel(t, cov) })
	for name := range (&svcHarness{}).actions() {
		if name != "" && cov.actions[name] == 0 {
			t.Errorf("action %q never ran", name)
		}
	}
	// PartiallyAllocated is not in the list on purpose: with releaseOnAllocation
	// (every order here) a partial order releases what it allocated in the same
	// call, so it shows PartiallyReleased; only a held order sits in
	// PartiallyAllocated, and the held path is not part of this model.
	for _, s := range []order.Status{
		order.StatusBackordered, order.StatusReleased, order.StatusPartiallyReleased,
		order.StatusShipped, order.StatusPartiallyShipped, order.StatusCancelled,
	} {
		if cov.statuses[s] == 0 {
			t.Errorf("no order ever reached %s", s)
		}
	}
	for _, oc := range []usecases.ShipmentOrderOutcome{
		usecases.ShipmentOrderShipped, usecases.ShipmentOrderNoChange, usecases.ShipmentOrderDuplicate,
		usecases.ShipmentOrderIgnoredNoOrders, usecases.ShipmentOrderIgnoredUnknownOrder, usecases.ShipmentOrderIgnoredNotShippable,
	} {
		if cov.outcomes[oc] == 0 {
			t.Errorf("shipment outcome %q never happened", oc)
		}
	}
}
