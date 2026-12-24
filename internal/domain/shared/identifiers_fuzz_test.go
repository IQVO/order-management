package shared_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/claudioed/order-management/internal/domain/shared"
)

// upperAlnumByte: an uppercase ASCII letter or digit (a multi-byte rune is never one).
func upperAlnumByte(r rune) bool { return r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' }

// FuzzNewFulfillmentSiteID: the parser accepts exactly the non-empty strings of uppercase
// ASCII letters and digits, an accepted value prints back as the input and re-parses to
// itself, and a rejection always wraps ErrInvalidFulfillmentSiteID.
func FuzzNewFulfillmentSiteID(f *testing.F) {
	for _, s := range []string{"", "SIM1", "sim1", "SIM-1", "S 1", "É", "A\x00", "0", "ZZZ999", "a", "\n"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, in string) {
		want := in != "" && !strings.ContainsFunc(in, func(r rune) bool { return !upperAlnumByte(r) })
		got, err := shared.NewFulfillmentSiteID(in)
		if (err == nil) != want {
			t.Fatalf("NewFulfillmentSiteID(%q) err=%v, want accepted=%v", in, err, want)
		}
		if err != nil {
			if !errors.Is(err, shared.ErrInvalidFulfillmentSiteID) {
				t.Fatalf("rejection of %q does not wrap ErrInvalidFulfillmentSiteID: %v", in, err)
			}
			return
		}
		if got.String() != in {
			t.Fatalf("String() = %q, want %q", got.String(), in)
		}
		if again, err := shared.NewFulfillmentSiteID(got.String()); err != nil || again != got {
			t.Fatalf("round trip of %q = (%q, %v)", in, again, err)
		}
	})
}

// FuzzNewIdentifiers: the order id, SKU and path id constructors accept exactly the
// non-empty strings and keep them byte-for-byte; NewPathIdOrDefault maps only "" to the
// default path.
func FuzzNewIdentifiers(f *testing.F) {
	for _, s := range []string{"", "o-1", " ", "pick", "\x00", "ÿ"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, in string) {
		oid, oerr := shared.NewOrderId(in)
		sku, serr := shared.NewSKU(in)
		pid, perr := shared.NewPathId(in)
		def, derr := shared.NewPathIdOrDefault(in)
		if (in == "") != (oerr != nil) || (in == "") != (serr != nil) || (in == "") != (perr != nil) {
			t.Fatalf("%q: errors order=%v sku=%v path=%v", in, oerr, serr, perr)
		}
		if derr != nil {
			t.Fatalf("NewPathIdOrDefault(%q) failed: %v", in, derr)
		}
		if in == "" {
			if def != shared.DefaultPathId {
				t.Fatalf("empty path id defaulted to %q", def)
			}
			return
		}
		if oid.String() != in || sku.String() != in || pid.String() != in || def.String() != in {
			t.Fatalf("%q was altered: %q %q %q %q", in, oid, sku, pid, def)
		}
	})
}
