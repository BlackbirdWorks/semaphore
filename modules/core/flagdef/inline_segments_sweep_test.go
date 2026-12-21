package flagdef_test

import (
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
)

// The members of the rows, as constants (the same text is used in many rows).
const (
	inlFrac      = "42.5"
	inlFracZero  = "42.0"
	inlCapE      = "1E3"
	inlExpThree  = "1e3"
	inlHuge      = "123456789012345678901234567890"
	inlNested    = "nested attribute"
	inlSayHi     = "say hi"
	inlUnicode   = "ünï ☃"
	inlLineFeed  = "a\nb"
	inlBackslash = `a\b`
	inlBadUTF8   = "a\xffb"
	inlExp       = "4.2e1"
	inlABC       = "abc"
	inlSpaced    = "a b"
	inlBracket   = "a]b, c"
)

type namedID string

// sweepFixture holds what a round trip needs, built once.
type sweepFixture struct {
	query string
}

func newSweepFixture(_ testing.TB, query string) sweepFixture {
	return sweepFixture{query: query}
}

// roundTrip builds a segment of the members, inlines the flag, and compares the answer of the relay (the flag with the
// segment) with the answer of the inlined flag over the probes. It returns true when the flag was refused.
func (sweep sweepFixture) roundTrip(tb testing.TB, members []string, probes []map[string]any) bool {
	tb.Helper()

	// a flag keeps what it resolved from the catalog it was first evaluated with: one flag for each segment
	svc := flagdef.NewService()
	original := onOffFlag(queryRule("r", sweep.query))
	require.NoError(tb, original.IsValid(svc))

	catalog, err := segment.NewCatalogWithSets(
		map[string]*segment.MemberSet{"s": segment.NewMemberSet(members)}, segment.Definition{Name: "s"},
	)
	require.NoError(tb, err)

	inlined, err := original.InlineSegments(func(string) ([]string, error) { return members, nil }, testInlineBytes)
	if err != nil {
		require.ErrorIs(tb, err, flagdef.ErrNotInlinable)

		return true
	}

	for _, attrs := range probes {
		builder := ffcontext.NewEvaluationContextBuilder("key")
		for name, value := range attrs {
			builder.AddCustom(name, value)
		}

		evalCtx := builder.Build()

		_, want := original.Value("f", evalCtx, flagdef.Context{Service: svc, SegmentCatalog: catalog})
		_, got := inlined.Value("f", evalCtx, flagdef.Context{Service: svc})

		if want.Variant != got.Variant {
			require.Equal(
				tb,
				want.Variant,
				got.Variant,
				"members %q attributes %#v (%v)",
				members,
				attrs,
				kindsOf(attrs),
			)
		}
	}

	return false
}

func kindsOf(attrs map[string]any) string {
	kinds := make([]string, 0, len(attrs))
	for _, value := range attrs {
		kinds = append(kinds, fmt.Sprintf("%T", value))
	}

	return strings.Join(kinds, ",")
}

func memberProbes(member, stripped string) []map[string]any {
	return []map[string]any{
		{inlUID: member}, {inlUID: stripped}, {inlUID: ""}, {}, {inlUID: member + " "}, {inlUID: " " + member},
		{inlUID: strings.ToUpper(member)},
	}
}

// Every rune of the basic plane, and a sample above, in the middle of a member: the member that is inlined answers as
// the relay does for itself and for the member without the rune; the others are refused. This is the proof of the
// allow-list of the runes.
func TestInlineSegmentMember_EveryRuneRoundTrips(t *testing.T) {
	t.Parallel()

	runes := make([]rune, 0, 0x10000+4096)
	for r := range rune(0x10000) {
		runes = append(runes, r)
	}

	for r := rune(0x10000); r <= 0x10FFFF; r += 0x101 {
		runes = append(runes, r)
	}

	// the ends of the planes, the specials
	runes = append(runes, 0x1F600, 0x1F9D1, 0xE0001, 0xE007F, 0x10FFFF, 0xFFFFD)

	const chunks = 16

	var accepted, refused atomic.Int64

	// the parallel subtests run after this function returns: the totals are read when they are all done
	t.Cleanup(func() {
		t.Logf("runes accepted %d, refused %d", accepted.Load(), refused.Load())
		assert.Positive(t, accepted.Load())
		assert.Positive(t, refused.Load())
	})

	for chunk := range chunks {
		t.Run(strconv.Itoa(chunk), func(t *testing.T) {
			t.Parallel()

			sweep := newSweepFixture(t, `uid in segment("s")`)

			for i := chunk; i < len(runes); i += chunks {
				member := "x" + string(runes[i]) + "y"
				if sweep.roundTrip(t, []string{member}, memberProbes(member, "xy")) {
					refused.Add(1)
				} else {
					accepted.Add(1)
				}
			}
		})
	}
}

// The runes that are refused are exactly the ones outside the allow-list: no control character, quote or backslash is
// let through, and the plain text is.
func TestInlinableMember_Table(t *testing.T) {
	t.Parallel()

	tests := map[string]struct {
		member string
		want   bool
	}{
		"plain":           {keyAlice, true},
		"space":           {inlSayHi, true},
		"unicode":         {inlUnicode, true},
		"emoji":           {"a😀b", true},
		"empty member":    {"", false},
		"line feed":       {inlLineFeed, false},
		"carriage return": {"a\rb", false},
		"tab":             {"a\tb", false},
		"nul":             {"a\x00b", false},
		"c1":              {"a\u0085b", false},
		"line separator":  {"a b", false},
		"quote":           {`a"b`, false},
		"backslash":       {inlBackslash, false},
		"invalid utf8":    {inlBadUTF8, false},
		"lone surrogate":  {"a\xed\xa0\x80b", false},
		"whole number":    {"42", false},
		"negative number": {"-5", false},
		"zero":            {"0", false},
		"huge number":     {inlHuge, false},
		"leading zero":    {"007", true},
		"plus":            {"+5", true},
		"exponent":        {inlExp, false},
		"fraction":        {inlFrac, false},
		"fraction zero":   {inlFracZero, false},
		"minus zero":      {"-0", false},
		"capital E":       {inlCapE, false},
		"dot only":        {"1.", true},
		"bare exponent":   {"1e", true},
		"sign only":       {"-", true},
		"hex":             {"0x2a", true},
		"mixed":           {"42a", true},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, flagdef.InlinableMember(tt.member))
		})
	}
}

// The attribute of a context holds any Go kind: the inlined rule answers as the relay for every kind and every member
// that is inlined (a member that reads as a whole number is refused, because the numeric kinds cannot all be read by
// the query language).
func TestInternalFlag_InlineSegments_EveryAttributeKind(t *testing.T) {
	t.Parallel()

	str := inlABC
	numbers := []any{
		int(42), int8(42), int16(42), int32(42), int64(42), uint(42), uint8(42), uint16(42), uint32(42), uint64(42),
		float32(
			42,
		), float64(42), float64(42.5), float32(42.5), math.Copysign(0, -1), math.NaN(), math.Inf(1), math.Inf(-1),
		int64(7), uint64(7), float64(7), float64(1 << 53), uint64(1 << 63), int64(-5), int64(math.MaxInt64),
		uint64(math.MaxUint64), float64(1e21),
	}
	others := []any{
		inlABC, "", "ABC", " abc", namedID(inlABC), &str, []byte(inlABC), true, false, nil, []any{inlABC},
		[]string{inlABC},
		map[string]any{"id": inlABC}, struct{ ID string }{inlABC}, "007", inlExp, "-0", "+5", inlSpaced,
	}

	sets := [][]string{
		{inlABC}, {"007"}, {inlExp}, {"-0"}, {"+5"}, {"42"}, {"7"}, {"-5"}, {"0"}, {inlABC, "42", "007"},
		{"1000000000000000000000"}, {"9223372036854775807"}, {"18446744073709551615"}, {"9007199254740992"},
		{inlSpaced, "42.5x"}, {},
	}

	probes := make([]map[string]any, 0, len(numbers)+len(others)+1)
	probes = append(probes, map[string]any{})

	for _, value := range append(numbers, others...) {
		probes = append(probes, map[string]any{inlUID: value})
	}

	queries := []string{`uid in segment("s")`, `not (uid in segment("s"))`}

	for _, query := range queries {
		sweep := newSweepFixture(t, query)

		for i, members := range sets {
			t.Run(fmt.Sprintf("%s/%d", query, i), func(t *testing.T) {
				t.Parallel()

				refused := sweep.roundTrip(t, members, probes)
				if refused {
					assert.True(t, slices.ContainsFunc(members, func(member string) bool {
						return member != "" && !flagdef.InlinableMember(member)
					}), "a refusal has a member that is not inlinable")
				}
			})
		}
	}
}

func FuzzInlineSegmentMember(f *testing.F) {
	for _, seed := range []string{
		inlLineFeed, "ab", inlSpaced, "\n", "1\n", "42", "007", "-0", "a\rb", "a\tb", "a\x00b", "a\u0085b", "a b", "a b",
		"\ufeff", `a"b`, inlBackslash, inlBadUTF8, inlBracket, "a,b", "or", "in", "//", "/*", "--", "#", "(", ")",
		inlUnicode, inlExpThree,
		"1.2.3", "2024-01-02", "0x2a", "+5", "x]",
	} {
		f.Add(seed)
	}

	sweep := newSweepFixture(f, `uid in segment("s")`)

	f.Fuzz(func(t *testing.T, member string) {
		sweep.roundTrip(t, []string{member}, append(memberProbes(member, strings.ReplaceAll(member, "\n", "")),
			map[string]any{inlUID: strings.ReplaceAll(member, " ", "")},
			map[string]any{inlUID: strings.Map(func(r rune) rune {
				if r < ' ' || r == 0x7f {
					return -1
				}

				return r
			}, member)},
		))
	})
}
