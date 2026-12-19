package releaseconfirmation_test

import (
	"testing"

	"pgregory.net/rapid"

	"github.com/claudioed/order-management/internal/domain/releaseconfirmation"
)

// This file completes the Confirmation model test of confirmation_prop_test.go: a
// reload command (the row goes through Snapshot -> Rehydrate and the next commands
// run on the reloaded row, as they do after a restart), an identity invariant, and
// the generator coverage the fleet standard asks for.

// confirmationCoverage counts what the generators reached across a whole rapid run.
type confirmationCoverage struct {
	actions map[string]int
	states  map[releaseconfirmation.State]int
	late    int // confirmations of an UNCONFIRMED row (ConfirmedLate)
}

func newConfirmationCoverage() *confirmationCoverage {
	return &confirmationCoverage{actions: map[string]int{}, states: map[releaseconfirmation.State]int{}}
}

func (c *confirmationCoverage) action(name string) {
	if c != nil {
		c.actions[name]++
	}
}

func (c *confirmationCoverage) observe(s releaseconfirmation.State) {
	if c != nil {
		c.states[s]++
	}
}

// reload persists and rebuilds the row; nothing observable may change.
func (h *confirmationHarness) reload() {
	back, err := releaseconfirmation.Rehydrate(releaseconfirmation.Snapshot{
		OrderID: h.c.OrderID(), LineNo: h.c.LineNo(), WorkUnitID: h.c.WorkUnitID(), PathID: h.c.PathID(),
		ReleasedAt: h.c.ReleasedAt(), State: h.c.State(), ConfirmedAt: h.c.ConfirmedAt(), UnconfirmedAt: h.c.UnconfirmedAt(),
	})
	if err != nil {
		h.t.Fatalf("Rehydrate refused a state the commands produced (%s): %v", h.c.State(), err)
	}
	h.c = back
}

// checkIdentity: no command ever changes which line the row is about.
func (h *confirmationHarness) checkIdentity() {
	if h.c.OrderID() != "o-1" || h.c.LineNo() != 2 || h.c.WorkUnitID() != "wu-1" || h.c.PathID() != "pick" || !h.c.ReleasedAt().Equal(h.released) {
		h.t.Fatalf("identity drifted: %s/%d/%s/%s/%v", h.c.OrderID(), h.c.LineNo(), h.c.WorkUnitID(), h.c.PathID(), h.c.ReleasedAt())
	}
}

func (h *confirmationHarness) actions() map[string]func(*rapid.T) {
	cmds := map[string]func(){
		"confirm": func() {
			if h.cov != nil && h.m.state == releaseconfirmation.StateUnconfirmed {
				h.cov.late++
			}
			h.confirm()
		},
		"markUnconfirmed": h.markUnconfirmed,
		"overdue":         h.overdue,
		"reload":          h.reload,
	}
	out := make(map[string]func(*rapid.T), len(cmds)+1)
	for name, fn := range cmds {
		out[name] = func(*rapid.T) {
			h.cov.action(name)
			fn()
		}
	}
	out[""] = func(*rapid.T) { h.check() }
	return out
}

func runConfirmationModel(t *rapid.T, cov *confirmationCoverage) {
	released := propTime(rapid.IntRange(0, 5).Draw(t, "released"))
	c, err := releaseconfirmation.NewPending("o-1", 2, "wu-1", "pick", released)
	if err != nil {
		t.Fatalf("NewPending: %v", err)
	}
	h := &confirmationHarness{t: t, c: c, m: confirmationModel{state: releaseconfirmation.StatePending}, released: released, cov: cov}
	t.Repeat(h.actions())
}

// TestPropReleaseConfirmationModelCoverage: the generators run every command and
// reach both non-initial states, including the late confirmation of an
// UNCONFIRMED row.
func TestPropReleaseConfirmationModelCoverage(t *testing.T) {
	cov := newConfirmationCoverage()
	rapid.Check(t, func(t *rapid.T) { runConfirmationModel(t, cov) })
	for name := range (&confirmationHarness{}).actions() {
		if name != "" && cov.actions[name] == 0 {
			t.Errorf("action %q never ran", name)
		}
	}
	for _, s := range []releaseconfirmation.State{releaseconfirmation.StateConfirmed, releaseconfirmation.StateUnconfirmed} {
		if cov.states[s] == 0 {
			t.Errorf("the row never reached %s", s)
		}
	}
	if cov.late == 0 {
		t.Errorf("no late confirmation (UNCONFIRMED -> CONFIRMED) was ever generated")
	}
}
