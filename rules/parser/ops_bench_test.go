package parser_test

import (
	"fmt"
	"maps"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/rules/parser"
)

const (
	benchPrereleaseVersion = "1.2.3-beta.1"
	benchProbeHit          = "hit"
	benchProbeMiss         = "miss"
	benchNobody            = "nobody"
)

// benchOpsInput is the context of the operator benchmarks: one attribute of each type that the operators read.
func benchOpsInput() map[string]any {
	return map[string]any{
		"s":   "hello world",
		"su":  "Hello World",
		"n":   42,
		"n64": int64(42),
		"f":   3.5,
		"fi":  3.0,
		"b":   true,
		"v":   "1.2.3",
		"vpr": benchPrereleaseVersion,
		"vp":  "v1.2.3-beta.1+build5",
		"ns":  "42",
		"nl":  nil,
		"a": map[string]any{
			"s": "x",
			"b": map[string]any{"c": map[string]any{"d": map[string]any{"e": map[string]any{"s": "deep"}}}},
		},
	}
}

type benchOpCase struct{ name, rule string }

// benchOpCases is one rule for each operator and each shape of failure, so that a row that allocates is found.
func benchOpCases() []benchOpCase {
	return []benchOpCase{
		{name: "str-eq", rule: `s eq "hello world"`},
		{name: "str-eq-upperlit", rule: `s eq "Hello World"`},
		{name: "str-eq-upperctx", rule: `su eq "hello world"`},
		{name: "str-ne", rule: `s ne "other"`},
		{name: "str-gt", rule: `s gt "abc"`},
		{name: "str-lt", rule: `s lt "zzz"`},
		{name: "str-ge", rule: `s ge "abc"`},
		{name: "str-le", rule: `s le "zzz"`},
		{name: "str-co", rule: `s co "o w"`},
		{name: "str-co-upperlit", rule: `s co "O W"`},
		{name: "str-sw", rule: `s sw "hello"`},
		{name: "str-ew", rule: `s ew "world"`},
		{name: "int-eq", rule: `n eq 42`},
		{name: "int-gt", rule: `n gt 10`},
		{name: "int-le", rule: `n le 100`},
		{name: "int64-eq", rule: `n64 eq 42`},
		{name: "float-eq", rule: `f eq 3.5`},
		{name: "float-gt", rule: `f gt 1.5`},
		{name: "float-ctx-int-rule-coerce", rule: `f gt 1`},
		{name: "int-ctx-float-rule-coerce", rule: `n gt 1.5`},
		{name: "bool-eq", rule: `b eq true`},
		{name: "null-eq", rule: `nl eq null`},
		{name: "present", rule: `s pr`},
		{name: "present-missing", rule: `zzz pr`},
		{name: "semver-gt", rule: `v gt 1.0.0`},
		{name: "semver-eq", rule: `v eq 1.2.3`},
		{name: "semver-ctx-v-prefix-pre", rule: `vp gt 1.0.0`},
		{name: "semver-lt", rule: `v lt 2.0.0`},
		{name: "semver-ctx-prerelease", rule: `vpr gt 1.0.0`},
		{name: "path-depth1", rule: `s eq "hello world"`},
		{name: "path-depth3", rule: `a.b.c pr`},
		{name: "path-depth6", rule: `a.b.c.d.e.s eq "deep"`},
		{name: "path-depth2", rule: `a.s eq "x"`},
		{name: "missing-eq", rule: `zzz eq "x"`},
		{name: "missing-int-gt", rule: `zzz gt 3`},
		{name: "mismatch-str-rule-int-ctx", rule: `n eq "42"`},
		{name: "mismatch-int-rule-str-ctx", rule: `ns eq 42`},
		{name: "mismatch-bool", rule: `n eq true`},
		{name: "mismatch-order-null", rule: `nl gt 3`},
		{name: "mismatch-semver-nonstr", rule: `n gt 1.0.0`},
		{name: "mismatch-semver-badctx", rule: `s gt 1.0.0`},
		{name: "int-in-5", rule: `n in [1, 2, 3, 4, 42]`},
		{name: "float-in-5", rule: `f in [1.5, 2.5, 3.5]`},
	}
}

// BenchmarkOps measures one Process call for each operator, and for each shape that fails: a missing attribute and an
// operand of the wrong type, which build no error.
func BenchmarkOps(b *testing.B) {
	input := benchOpsInput()

	for _, tt := range benchOpCases() {
		eval, err := parser.NewEvaluator(tt.rule)
		require.NoError(b, err)

		_, _ = eval.Process(input)

		b.Run(tt.name, func(b *testing.B) {
			b.ReportAllocs()

			for range b.N {
				_, _ = eval.Process(input)
			}
		})
	}
}

// benchInList is the list of size values that BenchmarkOpsIn looks in, and the values it looks for.
func benchInList(kind string, size int) (string, any, any) {
	parts := make([]string, size)

	for i := range parts {
		if kind == str {
			parts[i] = `"user-` + strconv.Itoa(i) + `"`
		} else {
			parts[i] = strconv.Itoa(i + 100)
		}
	}

	list := "[" + strings.Join(parts, ", ") + "]"

	if kind == str {
		return list, "user-" + strconv.Itoa(size-1), benchNobody
	}

	return list, size - 1 + 100, -1
}

// BenchmarkOpsIn measures IN for lists of 1 to 1024 strings and ints, with the value looked for at the end of the
// list (a hit) and not in it (a miss): where the hash set takes over from the scan.
func BenchmarkOpsIn(b *testing.B) {
	for _, kind := range []string{str, "int"} {
		attr := "s"
		if kind != str {
			attr = "n"
		}

		for _, size := range []int{1, 4, 8, 16, 32, 63, 64, 1024} {
			list, hit, miss := benchInList(kind, size)

			eval, err := parser.NewEvaluator(attr + " in " + list)
			require.NoError(b, err)

			for _, probe := range []struct {
				value any
				name  string
			}{{value: hit, name: benchProbeHit}, {value: miss, name: benchProbeMiss}} {
				input := maps.Clone(benchOpsInput())
				input[attr] = probe.value

				b.Run(fmt.Sprintf("%s/%s/n=%d", kind, probe.name, size), func(b *testing.B) {
					b.ReportAllocs()

					for range b.N {
						_, _ = eval.Process(input)
					}
				})
			}
		}
	}
}
