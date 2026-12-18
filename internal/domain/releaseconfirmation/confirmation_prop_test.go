package releaseconfirmation_test

import (
	"errors"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/order-management/internal/domain/releaseconfirmation"
	"github.com/claudioed/order-management/internal/domain/shared"
)

func releaseOrderID(s string) shared.OrderId { return shared.OrderId(s) }

var propBase = time.Date(2026, 10, 17, 9, 0, 0, 0, time.UTC)

func propTime(sec int) time.Time { return propBase.Add(time.Duration(sec) * time.Second) }

// confirmationModel is the expected process-manager row.
type confirmationModel struct {
	state         releaseconfirmation.State
	confirmedAt   *time.Time
	unconfirmedAt *time.Time
}

type confirmationHarness struct {
	t *rapid.T
	c releaseconfirmation.Confirmation
	m confirmationModel
}

func (h *confirmationHarness) confirm() {
	at := propTime(rapid.IntRange(0, 100).Draw(h.t, "at"))
	got := h.c.Confirm(at)
	var want releaseconfirmation.ConfirmResult
	switch h.m.state {
	case releaseconfirmation.StateConfirmed:
		want = releaseconfirmation.AlreadyConfirmed
	case releaseconfirmation.StateUnconfirmed:
		want = releaseconfirmation.ConfirmedLate
	default:
		want = releaseconfirmation.ConfirmedNow
	}
	if got != want {
		h.t.Fatalf("Confirm in %s = %d, want %d", h.m.state, got, want)
	}
	if want != releaseconfirmation.AlreadyConfirmed {
		h.m.state, h.m.confirmedAt = releaseconfirmation.StateConfirmed, &at // first confirmation time wins
	}
}

func (h *confirmationHarness) markUnconfirmed() {
	at := propTime(rapid.IntRange(0, 100).Draw(h.t, "at"))
	got := h.c.MarkUnconfirmed(at)
	if want := h.m.state == releaseconfirmation.StatePending; got != want {
		h.t.Fatalf("MarkUnconfirmed in %s = %v, want %v", h.m.state, got, want)
	}
	if got {
		h.m.state, h.m.unconfirmedAt = releaseconfirmation.StateUnconfirmed, &at
	}
}

func (h *confirmationHarness) overdue() {
	cutoff := propTime(rapid.IntRange(-5, 5).Draw(h.t, "cutoff"))
	want := h.m.state == releaseconfirmation.StatePending && h.c.ReleasedAt().Before(cutoff)
	if got := h.c.Overdue(cutoff); got != want {
		h.t.Fatalf("Overdue(%v) in %s released %v = %v, want %v", cutoff, h.m.state, h.c.ReleasedAt(), got, want)
	}
	// strictly before: released exactly at the cutoff is not overdue yet
	if h.c.Overdue(h.c.ReleasedAt()) {
		h.t.Fatalf("a line released exactly at the cutoff must not be overdue")
	}
}

func sameTime(a, b *time.Time) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.Equal(*b)
}

func (h *confirmationHarness) check() {
	if h.c.State() != h.m.state || !sameTime(h.c.ConfirmedAt(), h.m.confirmedAt) || !sameTime(h.c.UnconfirmedAt(), h.m.unconfirmedAt) {
		h.t.Fatalf("row = (%s, %v, %v), model (%s, %v, %v)", h.c.State(), h.c.ConfirmedAt(), h.c.UnconfirmedAt(), h.m.state, h.m.confirmedAt, h.m.unconfirmedAt)
	}
	snap := releaseconfirmation.Snapshot{
		OrderID: h.c.OrderID(), LineNo: h.c.LineNo(), WorkUnitID: h.c.WorkUnitID(), PathID: h.c.PathID(),
		ReleasedAt: h.c.ReleasedAt(), State: h.c.State(), ConfirmedAt: h.c.ConfirmedAt(), UnconfirmedAt: h.c.UnconfirmedAt(),
	}
	back, err := releaseconfirmation.Rehydrate(snap)
	if err != nil || back.State() != h.c.State() || !sameTime(back.ConfirmedAt(), h.c.ConfirmedAt()) || !sameTime(back.UnconfirmedAt(), h.c.UnconfirmedAt()) {
		h.t.Fatalf("snapshot round trip lost state: %v %+v", err, back)
	}
	if p := h.c.ConfirmedAt(); p != nil {
		*p = propTime(9999) // the accessor hands out a copy
		if got := h.c.ConfirmedAt(); got.Equal(propTime(9999)) {
			h.t.Fatalf("ConfirmedAt aliases the row")
		}
	}
}

// TestPropReleaseConfirmationStateMachine: PENDING -> CONFIRMED | UNCONFIRMED -> CONFIRMED
// under any sequence of Confirm / MarkUnconfirmed / Overdue: Confirm is idempotent and keeps
// the first confirmation time, a late confirmation keeps the unconfirmed audit time, only a
// PENDING line can become UNCONFIRMED (once), Overdue is "pending and strictly before".
func TestPropReleaseConfirmationStateMachine(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		released := propTime(rapid.IntRange(0, 5).Draw(t, "released"))
		c, err := releaseconfirmation.NewPending("o-1", 2, "wu-1", "pick", released)
		if err != nil {
			t.Fatalf("NewPending: %v", err)
		}
		h := &confirmationHarness{t: t, c: c, m: confirmationModel{state: releaseconfirmation.StatePending}}
		t.Repeat(map[string]func(*rapid.T){
			"confirm":         func(*rapid.T) { h.confirm() },
			"markUnconfirmed": func(*rapid.T) { h.markUnconfirmed() },
			"overdue":         func(*rapid.T) { h.overdue() },
			"":                func(*rapid.T) { h.check() },
		})
	})
}

// TestPropReleaseConfirmationRejectsInvalidIdentity: NewPending and Rehydrate reject, with
// ErrInvalidConfirmation, an empty order id, a non-positive line, an empty work unit, a zero
// release time and (Rehydrate) an unknown state.
func TestPropReleaseConfirmationRejectsInvalidIdentity(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		orderID := rapid.SampledFrom([]string{"", "o-1"}).Draw(t, "order")
		lineNo := rapid.IntRange(-2, 3).Draw(t, "line")
		wu := rapid.SampledFrom([]string{"", "wu"}).Draw(t, "wu")
		at := rapid.SampledFrom([]time.Time{{}, propBase}).Draw(t, "at")
		state := rapid.SampledFrom([]releaseconfirmation.State{"PENDING", "CONFIRMED", "UNCONFIRMED", "", "DONE"}).Draw(t, "state")
		okIdentity := orderID != "" && lineNo > 0 && wu != "" && !at.IsZero()

		_, err := releaseconfirmation.NewPending(releaseOrderID(orderID), lineNo, wu, "pick", at)
		if okIdentity != (err == nil) || (err != nil && !errors.Is(err, releaseconfirmation.ErrInvalidConfirmation)) {
			t.Fatalf("NewPending(%q,%d,%q,%v) err = %v", orderID, lineNo, wu, at, err)
		}
		_, err = releaseconfirmation.Rehydrate(releaseconfirmation.Snapshot{
			OrderID: releaseOrderID(orderID), LineNo: lineNo, WorkUnitID: wu, ReleasedAt: at, State: state,
		})
		knownState := state == "PENDING" || state == "CONFIRMED" || state == "UNCONFIRMED"
		if (okIdentity && knownState) != (err == nil) || (err != nil && !errors.Is(err, releaseconfirmation.ErrInvalidConfirmation)) {
			t.Fatalf("Rehydrate(%q,%d,%q,%v,%q) err = %v", orderID, lineNo, wu, at, state, err)
		}
	})
}
