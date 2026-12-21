package flagdef_test

import (
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// textStringer is a type with a String method that is no number: the query language reads it as its text.
type textStringer string

// panickingID has a String method that panics: the relay and the query language both read it as no member.
type panickingID struct{}

// typedUser is a typed parent object of a nested attribute: the relay reads its JSON form.
type typedUser struct {
	ID string `json:"id"`
}

func (s textStringer) String() string { return string(s) }

func (panickingID) String() string { panic("no text") }

// differentialValues holds an attribute value of every type that a context can hold, with the spellings that the
// member lists below can collide with.
func differentialValues() map[string]any {
	values := map[string]any{
		"string 42":           "42",
		"string 42.5":         inlFrac,
		"string 42.0":         inlFracZero,
		"string 1e3":          inlExpThree,
		"string 1E3":          inlCapE,
		"string true":         "true",
		"string TRUE":         "TRUE",
		"string x":            "x",
		"string X":            "X",
		"string x padded":     " x ",
		"string x tab padded": "\tx\t",
		"string empty":        "",
		"string é NFC":        "\u00e9",
		"string é NFD":        "e\u0301",
		"string unicode":      "ünï ☃",
		"string UNICODE":      "ÜNÏ ☃",
		"string time":         "2020-01-01 00:00:00 +0000 UTC",
		"string -0":           "-0",
		"string 0.0":          "0.0",
		"int 42":              42,
		"int8 42":             int8(42),
		"int16 42":            int16(42),
		"int32 42":            int32(42),
		"int64 42":            int64(42),
		"uint 42":             uint(42),
		"uint8 42":            uint8(42),
		"uint16 42":           uint16(42),
		"uint32 42":           uint32(42),
		"uint64 42":           uint64(42),
		"int64 max":           int64(math.MaxInt64),
		"uint64 max":          uint64(math.MaxUint64),
		"int -5":              -5,
		"int 0":               0,
		"int 1000":            1000,
		"float32 42":          float32(42),
		"float64 42":          float64(42),
		"float64 42.5":        42.5,
		"float32 42.5":        float32(42.5),
		"float64 1e3":         1e3,
		"float64 1e21":        1e21,
		"float64 2^53":        float64(1 << 53),
		"float64 -0":          math.Copysign(0, -1),
		"float64 NaN":         math.NaN(),
		"float64 +Inf":        math.Inf(1),
		"number 42":           jsonkit.Number("42"),
		"number 42.5":         jsonkit.Number(inlFrac),
		"number 42.0":         jsonkit.Number(inlFracZero),
		"number 1e3":          jsonkit.Number(inlExpThree),
		"number 1E3":          jsonkit.Number(inlCapE),
		"number -0":           jsonkit.Number("-0"),
		"number 0.0":          jsonkit.Number("0.0"),
		"number 1.5e1":        jsonkit.Number("1.5e1"),
		"number large":        jsonkit.Number(inlHuge),
		"bool true":           true,
		"bool false":          false,
		"nil value":           nil,
		"any list":            []any{"x"},
		"string list":         []string{"x"},
		"map object":          map[string]any{"id": "x"},
		"bytes":               []byte("x"),
		"stringer x":          textStringer("x"),
		"stringer 42.5":       textStringer(inlFrac),
		"stringer 42":         textStringer("42"),
		"time":                time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC),
		"duration":            42 * time.Nanosecond,
	}

	return values
}

func differentialMembers() []string {
	return []string{
		"42", inlFrac, inlFracZero, inlExpThree, inlCapE, "true", "TRUE", "x", "X", " x ", "é", "ünï ☃", "-0",
		"0.0", "1.5e1",
		"2020-01-01 00:00:00 +0000 UTC", "42ns", "x y", inlABC, "0", "-5", "1000", inlHuge,
	}
}

// An in-process client and the relay answer the same: for every attribute type and every member, the flag with the
// segment (relay) and the inlined flag (the rewritten rule through the rule engine) give the same variant, or the flag
// is refused as a whole and the client never gets it. A String method that panics is tried in the plain test only:
// under "not" the query language drops the whole rule where the relay drops the one term.
func TestInternalFlag_InlineSegments_DifferentialAttributeTypes(t *testing.T) {
	t.Parallel()

	values := differentialValues()
	queries := map[string]string{"attribute": `uid in segment("s")`, "negated": `not (uid in segment("s"))`}

	for queryName, query := range queries {
		for _, member := range differentialMembers() {
			t.Run(fmt.Sprintf("%s/%q", queryName, member), func(t *testing.T) {
				t.Parallel()

				svc := flagdef.NewService()
				original := onOffFlag(queryRule("r", query))
				require.NoError(t, original.IsValid(svc))

				catalog, err := segment.NewCatalogWithSets(
					map[string]*segment.MemberSet{"s": segment.NewMemberSet([]string{member})},
					segment.Definition{Name: "s"},
				)
				require.NoError(t, err)

				inlined, err := original.InlineSegments(
					func(string) ([]string, error) { return []string{member}, nil }, testInlineBytes,
				)
				if err != nil {
					require.ErrorIs(t, err, flagdef.ErrNotInlinable)
					assert.False(t, flagdef.InlinableMember(member), "only a member that is not inlinable is refused")

					return
				}

				for name, value := range values {
					evalCtx := ffcontext.NewEvaluationContextBuilder("key").AddCustom(inlUID, value).Build()

					_, want := original.Value("f", evalCtx, flagdef.Context{Service: svc, SegmentCatalog: catalog})
					_, got := inlined.Value("f", evalCtx, flagdef.Context{Service: svc})

					assert.Equal(t, want.Variant, got.Variant, "member %q, attribute %s (%#v)", member, name, value)
				}

				if query == queries["attribute"] {
					evalCtx := ffcontext.NewEvaluationContextBuilder("key").AddCustom(inlUID, panickingID{}).Build()

					_, want := original.Value("f", evalCtx, flagdef.Context{Service: svc, SegmentCatalog: catalog})
					_, got := inlined.Value("f", evalCtx, flagdef.Context{Service: svc})
					assert.Equal(t, want.Variant, got.Variant, "member %q, a String method that panics", member)
				}

				missing := ffcontext.NewEvaluationContext("key")
				_, want := original.Value("f", missing, flagdef.Context{Service: svc, SegmentCatalog: catalog})
				_, got := inlined.Value("f", missing, flagdef.Context{Service: svc})
				assert.Equal(t, want.Variant, got.Variant, "member %q, attribute missing", member)
			})
		}
	}
}

// A nested attribute whose parent is a typed object (a struct, a typed map) is read by the relay through its JSON form,
// where the query language reads a map only: such a flag is not inlined, whatever the parent, so a client never answers
// differently.
func TestInternalFlag_InlineSegments_DifferentialTypedParent(t *testing.T) {
	t.Parallel()

	parents := map[string]any{
		"map any":        map[string]any{"id": keyAlice},
		"map string":     map[string]string{"id": keyAlice},
		"struct":         typedUser{ID: keyAlice},
		"struct pointer": &typedUser{ID: keyAlice},
		"text":           keyAlice,
		"nil value":      nil,
	}

	for _, member := range []string{keyAlice, "bob", "x y"} {
		for _, query := range []string{`user.id in segment("s")`, `not (user.id in segment("s"))`} {
			t.Run(member+"/"+query, func(t *testing.T) {
				t.Parallel()

				svc := flagdef.NewService()
				original := onOffFlag(queryRule("r", query))
				require.NoError(t, original.IsValid(svc))

				_, err := original.InlineSegments(
					func(string) ([]string, error) { return []string{member}, nil }, testInlineBytes,
				)
				require.ErrorIs(t, err, flagdef.ErrNotInlinable)
				assert.Len(t, parents, 6)
			})
		}
	}
}
