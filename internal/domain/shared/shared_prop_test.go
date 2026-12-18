package shared_test

import (
	"errors"
	"strings"
	"testing"
	"unicode"
	"unicode/utf8"

	"pgregory.net/rapid"

	"github.com/claudioed/labor-performance/internal/domain/shared"
)

// propLiteral draws either one of the known literals or an arbitrary string, so both sides of every parser are hit.
func propLiteral(known ...string) *rapid.Generator[string] {
	return rapid.OneOf(rapid.SampledFrom(known), rapid.SampledFrom(known), rapid.String(), rapid.StringMatching(`[A-Za-z ]{0,8}`))
}

// TestTaskTypeParsersAgreeProp: for any string the strict and the lenient parser agree (strict accepts exactly what
// lenient maps to a non-empty type), only the exact upper-case literals are known, and a known type round-trips
// through its string form.
func TestTaskTypeParsersAgreeProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		s := propLiteral("PICK", "PACK", "SLAM", "pick", "REBIN", "").Draw(t, "s")
		strict, err := shared.NewTaskType(s)
		lenient := shared.ParseTaskTypeLenient(s)
		known := s == "PICK" || s == "PACK" || s == "SLAM"
		if (err == nil) != known || (lenient != "") != known {
			t.Fatalf("%q: strict err %v, lenient %q, known %v", s, err, lenient, known)
		}
		if known && (strict != lenient || string(strict) != s || shared.ParseTaskTypeLenient(string(strict)) != strict) {
			t.Fatalf("%q: strict %q lenient %q do not round-trip", s, strict, lenient)
		}
		if !known && (strict != "" || !errors.Is(err, shared.ErrUnknownTaskType)) {
			t.Fatalf("%q: refused with (%q, %v), want the empty type and ErrUnknownTaskType", s, strict, err)
		}
	})
}

// TestHandlingUnitParsersAgreeProp: the strict parser accepts the empty string and the three literals, the lenient one
// maps everything else to the empty unit, and a unit round-trips through its string form.
func TestHandlingUnitParsersAgreeProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		s := propLiteral("EACH", "CASE", "PALLET", "INNER", "each", "").Draw(t, "s")
		strict, err := shared.NewHandlingUnit(s)
		lenient := shared.ParseHandlingUnitLenient(s)
		known := s == "EACH" || s == "CASE" || s == "PALLET"
		if (err == nil) != (known || s == "") || (lenient != "") != known {
			t.Fatalf("%q: strict err %v, lenient %q", s, err, lenient)
		}
		if err == nil && (string(strict) != s || shared.ParseHandlingUnitLenient(string(strict)) != lenient) {
			t.Fatalf("%q: strict %q lenient %q do not round-trip", s, strict, lenient)
		}
		if err != nil && (strict != "" || !errors.Is(err, shared.ErrUnknownHandlingUnit)) {
			t.Fatalf("%q: refused with (%q, %v)", s, strict, err)
		}
	})
}

// TestSiteCodeGrammarProp: a site code is accepted iff it is valid UTF-8 of at most 32 code points with no whitespace
// (the empty code means every site); an accepted code is returned unchanged and re-validates to itself.
func TestSiteCodeGrammarProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		s := rapid.OneOf(
			rapid.String(),
			rapid.StringMatching(`[A-Z0-9-]{0,40}`),
			rapid.StringMatching(`[A-Za-z0-9é\x{3000}\t -]{0,34}`),
			rapid.Map(rapid.SliceOfN(rapid.SampledFrom([]rune{'é', '日', 'a'}), 0, 40), func(r []rune) string { return string(r) }),
			rapid.Map(rapid.SliceOfN(rapid.SampledFrom([]byte{'a', 0xff, ' ', '\n'}), 0, 5), func(b []byte) string { return string(b) }),
		).Draw(t, "s")
		got, err := shared.NewSiteCode(s)
		want := utf8.ValidString(s) && utf8.RuneCountInString(s) <= shared.MaxSiteCodeLength && !strings.ContainsFunc(s, unicode.IsSpace)
		if (err == nil) != want {
			t.Fatalf("NewSiteCode(%q) err %v, want accepted=%v", s, err, want)
		}
		if err != nil {
			if got != "" || !errors.Is(err, shared.ErrInvalidSiteCode) {
				t.Fatalf("NewSiteCode(%q) refused with (%q, %v)", s, got, err)
			}
			return
		}
		again, err := shared.NewSiteCode(string(got))
		if string(got) != s || err != nil || again != got {
			t.Fatalf("NewSiteCode(%q) = %q, re-validated to (%q, %v)", s, got, again, err)
		}
	})
}
