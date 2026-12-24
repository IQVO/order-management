package processpath

import (
	"errors"
	"strings"
	"testing"

	"pgregory.net/rapid"
)

func matchesFamily(lowerID, lowerPrefix string) bool {
	return lowerID == lowerPrefix || strings.HasPrefix(lowerID, lowerPrefix+"-")
}

func drawDefs(t *rapid.T, segment *rapid.Generator[string]) []PathDefinition {
	defs := make([]PathDefinition, rapid.IntRange(0, 5).Draw(t, "n"))
	seen := map[string]bool{}
	for i := range defs {
		prefix := ""
		if rapid.Float64Range(0, 1).Draw(t, "empty?") > 0.15 {
			prefix = strings.Join(rapid.SliceOfN(segment, 1, 2).Draw(t, "prefix parts"), "-")
		}
		if seen[strings.ToLower(prefix)] {
			prefix = "" // two defs with the same prefix are an ambiguous catalogue; keep prefixes distinct
		}
		seen[strings.ToLower(prefix)] = true
		defs[i] = PathDefinition{Id: string(rune('A' + i)), MatchPrefix: prefix}
	}
	return defs
}

// longestMatchLen is the oracle: the length of the longest non-empty prefix whose family
// contains the id, or -1.
func longestMatchLen(defs []PathDefinition, lowerID string) int {
	best := -1
	for _, d := range defs {
		p := strings.ToLower(d.MatchPrefix)
		if p != "" && matchesFamily(lowerID, p) {
			best = max(best, len(p))
		}
	}
	return best
}

// TestPropCatalogueLookupLongestPrefix: Lookup returns the definition with the LONGEST
// match prefix such that the lower-cased id equals the prefix or starts with prefix+"-"
// (case-insensitive, empty prefixes ignored), and ErrUnknownPath when none matches; a bare
// substring prefix without the separator never matches.
func TestPropCatalogueLookupLongestPrefix(t *testing.T) {
	segment := rapid.SampledFrom([]string{"pick", "Pick", "PACK", "pack", "rebin", "x"})
	rapid.Check(t, func(t *rapid.T) {
		defs := drawDefs(t, segment)
		id := strings.Join(rapid.SliceOfN(segment, 0, 3).Draw(t, "id parts"), rapid.SampledFrom([]string{"-", ""}).Draw(t, "sep"))

		got, err := New(defs).Lookup(id)

		lower := strings.ToLower(id)
		want := longestMatchLen(defs, lower)
		if want == -1 {
			if !errors.Is(err, ErrUnknownPath) {
				t.Fatalf("Lookup(%q) = (%+v, %v), want ErrUnknownPath", id, got, err)
			}
			return
		}
		p := strings.ToLower(got.MatchPrefix)
		if err != nil || len(p) != want || !matchesFamily(lower, p) {
			t.Fatalf("Lookup(%q) = (%+v, %v), want a matching prefix of length %d (defs %+v)", id, got, err, want, defs)
		}
	})
}

// TestPropCatalogueIsACopy: New copies its input, so mutating the caller's slice afterwards
// never changes what Lookup answers.
func TestPropCatalogueIsACopy(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		prefix := rapid.StringMatching(`[a-z]{1,6}`).Draw(t, "prefix")
		defs := []PathDefinition{{Id: "one", MatchPrefix: prefix}}
		c := New(defs)
		defs[0].MatchPrefix = "zzzzzzzzzz"
		if got, err := c.Lookup(prefix); err != nil || got.Id != "one" {
			t.Fatalf("Lookup(%q) = (%+v, %v) after the caller mutated its slice", prefix, got, err)
		}
	})
}
