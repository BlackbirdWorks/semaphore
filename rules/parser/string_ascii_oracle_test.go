package parser_test

import (
	"math/rand/v2"
	"strconv"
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
	case "co":
		return strings.Contains(low, r)
	case "gt":
		return low > r
	case "lt":
		return low < r
	case "ge":
		return low >= r
	case "le":
		return low <= r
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

	ops := []string{"eq", "ne", "sw", "ew", "co", "gt", "lt", "ge", "le"}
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
				case "co":
					got, err = oper.CO(left, right)
				case "gt":
					got, err = oper.GT(left, right)
				case "lt":
					got, err = oper.LT(left, right)
				case "ge":
					got, err = oper.GE(left, right)
				case "le":
					got, err = oper.LE(left, right)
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

	for _, opName := range []string{"eq", "ne", "sw", "ew", "co", "gt", "lt", "ge", "le"} {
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

func TestStringOperationASCIIFastPathRandomPairs(t *testing.T) {
	t.Parallel()

	// ASCII of both cases, the bytes that fold or end an ASCII run, multi-byte runes and invalid UTF-8
	pieces := []string{"a", "B", "c", "Z", "k", "K", "\u212a", "é", "İ", "ß", "\xff", "\xc3", "0", "-", " ", "ab", "AB"}
	random := rand.New(rand.NewPCG(7, 11))

	build := func() string {
		var sb strings.Builder

		for range random.IntN(7) {
			sb.WriteString(pieces[random.IntN(len(pieces))])
		}

		if random.IntN(40) == 0 {
			sb.WriteString(strings.Repeat("aB", 150))
		}

		return sb.String()
	}

	type pair struct{ left, right string }

	pairs := make([]pair, 0, 2000)

	for range 2000 {
		left := build()
		right := build()

		if random.IntN(3) == 0 && len(left) > 1 {
			// a window of the left: the right then matches part of it
			start := random.IntN(len(left))
			right = left[start:]
		}

		pairs = append(pairs, pair{left: left, right: right})
	}

	var oper parser.StringOperation

	ops := map[string]func(l, r parser.Operand) (bool, error){
		"eq": oper.EQ, "ne": oper.NE, "sw": oper.SW, "ew": oper.EW, "co": oper.CO,
		"gt": oper.GT, "lt": oper.LT, "ge": oper.GE, "le": oper.LE,
	}

	for opName, run := range ops {
		for _, p := range pairs {
			got, err := run(p.left, p.right)
			require.NoError(t, err)
			require.Equal(t, oldStringMatch(opName, p.left, p.right, true), got, "%s %q %q", opName, p.left, p.right)

			eval, err := parser.NewEvaluator(nameAttr + " " + opName + " " + strconv.Quote(p.right))
			if err != nil {
				continue // a literal that the grammar refuses (invalid UTF-8, a quote)
			}

			compiled, err := eval.Process(map[string]any{nameAttr: p.left})
			require.NoError(t, err)
			require.Equal(t, oldStringMatch(opName, p.left, p.right, true), compiled, "compiled %s %q %q", opName, p.left, p.right)
		}
	}
}
