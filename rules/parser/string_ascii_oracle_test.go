package parser_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/rules/parser"
)

const nameAttr = "name"

// oldStringMatch is the implementation before the ASCII fast path: the oracle.
func oldStringMatch(opName, left, right string, foldRight bool) bool {
	low := strings.ToLower(left)
	r := right

	if foldRight {
		r = strings.ToLower(right)
	}

	switch opName {
	case "eq":
		return low == r
	case "ne":
		return low != r
	case "sw":
		return strings.HasPrefix(low, r)
	default:
		return strings.HasSuffix(low, r)
	}
}

func stringOracleSamples() []string {
	return []string{
		"", "a", "A", "abc", "ABC", "AbC", "alice-USER", "ALICE-user", "straße", "STRASSE", "ſ", "S", "s", "ss",
		"İ", "i̇", "I", "i", "ı", "K", "k", "K", "Ǆ", "ǆ", "ǅ", "ΑΣ", "ας", "σ", "ÀB", "àb", "a\x00b",
		"\xff", "a\xffB", "A\xc3", "\xc3\xa9", "É", "é", strings.Repeat("Ab", 5000), strings.Repeat("aB", 5000) + "é",
		strings.Repeat("x", 100000) + "TAIL", "tail",
	}
}

func TestStringOperationASCIIFastPathMatchesOldImplementation(t *testing.T) {
	t.Parallel()

	ops := []string{"eq", "ne", "sw", "ew"}
	samples := stringOracleSamples()

	// every string of up to two pieces of a mixed alphabet, ASCII, Unicode folding corners and invalid UTF-8
	alphabet := []string{"", "a", "B", "z", "Z", "é", "K", "\u212a", "ß", "ſ", "İ", "\xff", " ", "-", "0"}
	for _, first := range alphabet {
		for _, second := range alphabet {
			samples = append(samples, first+second, first+second+first)
		}
	}

	var oper parser.StringOperation

	for _, opName := range ops {
		for _, left := range samples {
			for j, right := range samples {
				if len(left) > 20 && j%7 != 0 { // keep the product small for the long rows
					continue
				}

				var got bool

				var err error

				switch opName {
				case "eq":
					got, err = oper.EQ(left, right)
				case "ne":
					got, err = oper.NE(left, right)
				case "sw":
					got, err = oper.SW(left, right)
				default:
					got, err = oper.EW(left, right)
				}

				require.NoError(t, err)
				require.Equal(t, oldStringMatch(opName, left, right, true), got, "%s %q %q", opName, left, right)
			}
		}
	}

	_, err := oper.EQ(nil, "a")
	require.ErrorIs(t, err, parser.ErrEvalOperandMissing)

	_, err = oper.EQ(1, "a")
	require.Error(t, err)
}

func TestStringOperationASCIIFastPathCompiledRules(t *testing.T) {
	t.Parallel()

	literals := []string{"alice", "ALICE", "Alice-User", "straße", "ſ", "k", "K", "i", "İ", "é", "ß", "ab"}
	lefts := stringOracleSamples()[:40]

	for _, opName := range []string{"eq", "ne", "sw", "ew"} {
		for _, lit := range literals {
			eval, err := parser.NewEvaluator(nameAttr + " " + opName + ` "` + lit + `"`)
			require.NoError(t, err)

			for _, left := range lefts {
				got, procErr := eval.Process(map[string]any{nameAttr: left})
				require.NoError(t, procErr)
				assert.Equal(t, oldStringMatch(opName, left, lit, true), got, "%s %q %q", opName, left, lit)
			}
		}
	}
}
