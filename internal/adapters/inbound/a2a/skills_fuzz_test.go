package a2a

import (
	"context"
	"encoding/json"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/a2aproject/a2a-go/v2/a2asrv"
	"pgregory.net/rapid"
)

// FuzzAnswerSkillRequest: whatever text a delegating agent puts in the first message part,
// answer never panics and always replies with one envelope that carries exactly one of
// data or problem; input that is not a JSON document is never answered with data.
func FuzzAnswerSkillRequest(f *testing.F) {
	for _, s := range []string{
		``, `{}`, `null`, `[]`, `{"skill":"order_status","arguments":{"orderId":"ORD-1"}}`,
		`{"skill":"order_status","arguments":{"orderId":""}}`, `{"skill":"order_status","arguments":{"orderId":"ORD-1"}}}`, `{"skill":"order_status","arguments":{"orderId":"ORD-1","x":1}}`,
		`{"skill":"promise_health","arguments":{"from":"2026-09-14T08:00:00Z","to":"2026-09-14T10:00:00Z"}}`,
		`{"skill":"promise_health","arguments":{"from":"x"}}`, `{"skill":"nope"}`, `{"skill":"order_status"}}`,
		`{"skill":"order_status","arguments":[1]}`, "{\"skill\":\"\x00\"}",
	} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, text string) {
		h := newHarness(t)
		h.seedOrder(t)
		ec := &a2asrv.ExecutorContext{Message: a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart(text))}
		ev := answer(context.Background(), h.deps, ec)
		msg, ok := ev.(*a2a.Message)
		if !ok || len(msg.Parts) < 1 {
			t.Fatalf("answer returned %T, want a Message with an envelope part", ev)
		}
		data, ok := msg.Parts[0].Content.(a2a.Data)
		if !ok {
			t.Fatalf("first reply part is %T, want the data envelope", msg.Parts[0].Content)
		}
		env, ok := data.Value.(envelope)
		if !ok {
			t.Fatalf("envelope is %T", data.Value)
		}
		if (env.Data == nil) == (env.Problem == nil) {
			t.Fatalf("envelope must carry exactly one of data/problem: %+v", env)
		}
		if env.Problem != nil && (env.Problem.Status < 400 || env.Problem.Status > 599) {
			t.Fatalf("problem status %d is not an HTTP error class", env.Problem.Status)
		}
		if env.Data != nil && !json.Valid([]byte(text)) {
			t.Fatalf("non-JSON input %q was answered with data", text)
		}
	})
}

// FuzzDecodeStrictSkillArgs: the strict decoder, aimed at the real argument structs, never
// panics and accepts only a single JSON document (or an absent one); unknown fields are
// refused.
func FuzzDecodeStrictSkillArgs(f *testing.F) {
	for _, s := range []string{``, `{}`, `{"orderId":"o"}`, `{"orderId":"o"}}`, `{"from":"a","to":"b","pathId":"p"}`, `{"nope":1}`, `[]`, `{"orderId":1}`, `{"orderId":"o"} {}`} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		var o orderStatusArgs
		var p promiseHealthArgs
		var r skillRequest
		for _, dst := range []any{&o, &p, &r} {
			if err := decodeStrict([]byte(raw), dst); err == nil {
				trimmed := json.Valid([]byte(raw))
				blank := strings.TrimSpace(raw) == ""
				if !trimmed && !blank {
					t.Fatalf("decodeStrict(%T) accepted invalid JSON %q", dst, raw)
				}
			}
		}
	})
}

// FuzzParseRequiredTime: a timestamp argument is accepted exactly when it is a non-blank
// RFC3339 time, and the accepted value re-formats to a time that parses to the same instant.
func FuzzParseRequiredTime(f *testing.F) {
	for _, s := range []string{``, ` `, `2026-09-14T08:00:00Z`, `2026-09-14T08:00:00+02:00`, `2026-09-14`, `2026-02-30T00:00:00Z`, `x`} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		got, p := parseRequiredTime("from", raw)
		want, err := time.Parse(time.RFC3339, raw)
		if p != nil {
			if p.Status != 400 {
				t.Fatalf("problem status = %d, want 400", p.Status)
			}
			if err == nil && strings.TrimSpace(raw) != "" {
				t.Fatalf("valid RFC3339 %q rejected: %+v", raw, p)
			}
			return
		}
		if err != nil || !got.Equal(want) {
			t.Fatalf("accepted %q as %v (err %v)", raw, got, err)
		}
		if back, err := time.Parse(time.RFC3339Nano, got.Format(time.RFC3339Nano)); err != nil || !back.Equal(got) {
			t.Fatalf("time %v does not round-trip: %v", got, err)
		}
	})
}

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
