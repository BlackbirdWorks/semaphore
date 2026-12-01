package parser_test

import (
	"fmt"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/rules/parser"
)

func benchOpsInput() map[string]any {
	return map[string]any{
		"s": "hello world", "su": "Hello World", "n": 42, "n64": int64(42), "f": 3.5, "fi": 3.0, "b": true,
		"v": "1.2.3", "vpr": "1.2.3-beta.1", "vp": "v1.2.3-beta.1+build5", "ns": "42", "nl": nil,
		"a": map[string]any{"s": "x", "b": map[string]any{"c": map[string]any{"d": map[string]any{"e": map[string]any{"s": "deep"}}}}},
	}
}

type benchOpCase struct{ name, rule string }

func benchOpCases() []benchOpCase {
	return []benchOpCase{
		{"str-eq", `s eq "hello world"`},
		{"str-eq-upperlit", `s eq "Hello World"`},
		{"str-eq-upperctx", `su eq "hello world"`},
		{"str-ne", `s ne "other"`},
		{"str-gt", `s gt "abc"`},
		{"str-lt", `s lt "zzz"`},
		{"str-ge", `s ge "abc"`},
		{"str-le", `s le "zzz"`},
		{"str-co", `s co "o w"`},
		{"str-co-upperlit", `s co "O W"`},
		{"str-sw", `s sw "hello"`},
		{"str-ew", `s ew "world"`},
		{"int-eq", `n eq 42`},
		{"int-gt", `n gt 10`},
		{"int-le", `n le 100`},
		{"int64-eq", `n64 eq 42`},
		{"float-eq", `f eq 3.5`},
		{"float-gt", `f gt 1.5`},
		{"float-ctx-int-rule-coerce", `f gt 1`},
		{"int-ctx-float-rule-coerce", `n gt 1.5`},
		{"bool-eq", `b eq true`},
		{"null-eq", `nl eq null`},
		{"present", `s pr`},
		{"present-missing", `zzz pr`},
		{"semver-gt", `v gt 1.0.0`},
		{"semver-eq", `v eq 1.2.3`},
		{"semver-ctx-v-prefix-pre", `vp gt 1.0.0`},
		{"semver-lt", `v lt 2.0.0`},
		{"semver-ctx-prerelease", `vpr gt 1.0.0`},
		{"path-depth1", `s eq "hello world"`},
		{"path-depth3", `a.b.c pr`},
		{"path-depth6", `a.b.c.d.e.s eq "deep"`},
		{"path-depth2", `a.s eq "x"`},
		{"missing-eq", `zzz eq "x"`},
		{"missing-int-gt", `zzz gt 3`},
		{"mismatch-str-rule-int-ctx", `n eq "42"`},
		{"mismatch-int-rule-str-ctx", `ns eq 42`},
		{"mismatch-bool", `n eq true`},
		{"mismatch-order-null", `nl gt 3`},
		{"mismatch-semver-nonstr", `n gt 1.0.0`},
		{"mismatch-semver-badctx", `s gt 1.0.0`},
		{"int-in-5", `n in [1, 2, 3, 4, 42]`},
		{"float-in-5", `f in [1.5, 2.5, 3.5]`},
	}
}

func BenchmarkOps(b *testing.B) {
	in := benchOpsInput()
	for _, c := range benchOpCases() {
		ev, err := parser.NewEvaluator(c.rule)
		require.NoError(b, err)
		_, _ = ev.Process(in)
		b.Run(c.name, func(b *testing.B) {
			b.ReportAllocs()
			for range b.N {
				_, _ = ev.Process(in)
			}
		})
	}
}

func BenchmarkOpsIn(b *testing.B) {
	in := benchOpsInput()
	for _, kind := range []string{"str", "int"} {
		for _, n := range []int{1, 4, 8, 16, 32, 63, 64, 1024} {
			parts := make([]string, n)
			for i := range parts {
				if kind == "str" {
					parts[i] = `"user-` + strconv.Itoa(i) + `"`
				} else {
					parts[i] = strconv.Itoa(i + 100)
				}
			}
			list := "[" + strings.Join(parts, ", ") + "]"
			attr := "s"
			hit := "user-" + strconv.Itoa(n-1)
			miss := "nobody"
			if kind == "int" {
				attr = "n"
				hit, miss = "", ""
			}
			for _, probe := range []string{"hit", "miss"} {
				m := map[string]any{}
				for k, v := range in {
					m[k] = v
				}
				switch {
				case kind == "str" && probe == "hit":
					m["s"] = hit
				case kind == "str":
					m["s"] = miss
				case probe == "hit":
					m["n"] = n - 1 + 100
				default:
					m["n"] = -1
				}
				ev, err := parser.NewEvaluator(attr + " in " + list)
				require.NoError(b, err)
				_, _ = ev.Process(m)
				b.Run(fmt.Sprintf("%s/%s/n=%d", kind, probe, n), func(b *testing.B) {
					b.ReportAllocs()
					for range b.N {
						_, _ = ev.Process(m)
					}
				})
			}
		}
	}
}

