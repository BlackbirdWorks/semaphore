package parser_test

import (
	"fmt"
	"maps"
	"math"
	"runtime"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/rules/parser"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

const (
	debugError   = "debug error"
	orOperator   = " or "
	yInOneToFive = `y IN [1, 2, 3, 4, 5]`
)

const (
	zEqAsdada      = `z eq "asdada"`
	jhGtOneTwoZero = `jh gt 1.2.0`
)

const (
	attrAppVersion = "appVersion"
	attrAddress    = "address"
	attrCountry    = "country"
	attrBeta       = "beta"
	versionOneZero = "1.0.0"
)

const (
	str = "str"
)

const (
	benchPrereleaseVersion = "1.2.3-beta.1"
	benchProbeHit          = "hit"
	benchProbeMiss         = "miss"
	benchNobody            = "nobody"
)

type benchOpCase struct{ name, rule string }

func benchConditions() []string {
	return []string{
		xEqOne,
		yInOneToFive,
		`z in ["abcd", "efghijkl", "asdoihadoihasoihsaoasihasdoihdadoiahsdoihdasodha", "asdoisahdadoihasdoisdwoqeioheqcnac"]`,
		`(a > 123 or b <= 456)`,
		`(aa == 123123131.1232313131312312 or bb == 1231.1312313123123131231)`,
		`(jh gt "1.2.3" or kl le "1.4.56")`,
	}
}

// logicalRule joins conditions with "or", wrapping each one in parentheses
// depth times.
func logicalRule(conds []string, depth int) string {
	parts := make([]string, len(conds))
	for i, c := range conds {
		parts[i] = strings.Repeat("(", depth) + c + strings.Repeat(")", depth)
	}

	return strings.Join(parts, orOperator)
}

// bigRule repeats conditions 100 times, each wrapped in three parentheses.
// Every repetition must be joined with "or": since rules are validated
// strictly, a missing join makes NewEvaluator reject the rule.
func bigRule() string {
	conds := make([]string, 0, 100*len(benchConditions()))
	for range 100 {
		conds = append(conds, benchConditions()...)
	}

	return logicalRule(conds, 3)
}

func newBenchEvaluator(b *testing.B, rule string) *parser.Evaluator {
	b.Helper()

	ev, err := parser.NewEvaluator(rule)
	require.NoError(b, err)

	return ev
}

// checkBenchProcess fails the benchmark unless rule evaluates to want on
// input with no error and no debug error, so an input that does not match
// the rule cannot silently turn a benchmark into an error-path benchmark.
// It returns the evaluator, which has now had its first Process call.
func checkBenchProcess(b *testing.B, rule string, input map[string]any, want bool) *parser.Evaluator {
	b.Helper()
	eval := newBenchEvaluator(b, rule)
	got, debug, err := eval.ProcessDebug(input)
	require.NoError(b, err)
	require.Equal(b, want, got)
	require.Nil(b, debug)

	return eval
}

func benchNewAndProcess(b *testing.B, rule string) {
	b.Helper()

	benchInput := newBenchInput()

	b.Helper()
	checkBenchProcess(b, rule, benchInput, false)
	b.ReportAllocs()
	b.ResetTimer()

	for range b.N {
		ev := newBenchEvaluator(b, rule)

		_, err := ev.Process(benchInput)
		if err != nil {
			require.NoError(b, err)
		}
	}
}

func BenchmarkLogicalExpression(b *testing.B) {
	benchNewAndProcess(b, logicalRule(benchConditions(), 0))
}

func BenchmarkLogicalExpressionBig(b *testing.B) {
	benchNewAndProcess(b, bigRule())
}

func BenchmarkLogicalExpressionBigTreeCached(b *testing.B) {
	benchInput := newBenchInput()
	eval := checkBenchProcess(b, bigRule(), benchInput, false)
	b.ReportAllocs()
	b.ResetTimer()

	for range b.N {
		_, err := eval.Process(benchInput)
		if err != nil {
			require.NoError(b, err)
		}
	}
}

func BenchmarkLogicalExpressionNested(b *testing.B) {
	benchNewAndProcess(b, logicalRule(benchConditions(), 3))
}

// BenchmarkProcess measures evaluation of an already-parsed rule, which is the
// hot path for callers that cache the *Evaluator. The DebugErr cases measure
// the cold path that builds a debug error, on purpose.
func BenchmarkProcess(b *testing.B) {
	benchInput := newBenchInput()

	rules := []struct {
		name      string
		rule      string
		want      bool
		wantDebug bool
	}{
		{name: "IntEq", rule: xEqOne},
		{name: "IntIn", rule: yInOneToFive},
		{name: "StringEq", rule: zEqAsdada, want: true},
		{
			name: "StringIn",
			rule: `z in ["abcd", "efghijkl", "asdada", "asdoisahdadoihasdoisdwoqeioheqcnac"]`,
			want: true,
		},
		{name: "FloatCmp", rule: `aa == 123123131.1232313131312312`},
		{name: "Version", rule: jhGtOneTwoZero, want: true},
		{name: "Nested", rule: uPlanEqProAnd, want: true},
		{name: "Logical", rule: `(x eq 1 or y eq 2) and (z eq "nope" or b > 100)`},
		{name: "Mixed", rule: strings.Join(benchConditions(), orOperator)},
		{name: "DebugErr/TypeMismatch", rule: `z gt 123`, wantDebug: true},
		{name: "DebugErr/Missing", rule: `missing eq "x"`, wantDebug: true},
	}
	for _, tt := range rules {
		b.Run(tt.name, func(b *testing.B) {
			eval := newBenchEvaluator(b, tt.rule)
			got, debug, err := eval.ProcessDebug(benchInput)
			require.NoError(b, err)
			require.Equal(b, tt.want, got)
			require.Equal(b, tt.wantDebug, debug != nil, debugError)
			b.ReportAllocs()
			b.ResetTimer()

			for range b.N {
				_, procErr := eval.Process(benchInput)
				if procErr != nil {
					require.NoError(b, procErr)
				}
			}
		})
	}
}

// BenchmarkProcessParallel measures Process on one evaluator shared by
// concurrent callers; run it with -cpu 1,8 to see contention.
func BenchmarkProcessParallel(b *testing.B) {
	const rule = `x eq 1 and y in [1, 2, 3]`

	items := map[string]any{"x": 1, "y": 2}
	ev := checkBenchProcess(b, rule, items, true)
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_, err := ev.Process(items)
			assert.NoError(b, err)
		}
	})
}

// newBenchInput returns a correctly typed value for every attribute the
// benchmark rules read, so they evaluate without errors or debug errors.
// Each condition of benchConditions is false for it, so an or-chain of them is
// walked to the end:
//
//	x eq 1                       x is 123
//	y IN [1, 2, 3, 4, 5]          y is 2345
//	z in ["abcd", ...]            z is "asdada"
//	a > 123 or b <= 456           a is 100, b is 123131
//	aa == ... or bb == ...        aa is 123123.123131232113, bb is 1.5
//	jh gt "1.2.3" or kl le "1.4.56"
//	                              (string comparisons) jh is "1.2.3",
//	                              kl is "1.5" > "1.4.56"
func newBenchInput() map[string]any {
	return map[string]any{
		"x":  123,
		"y":  2345,
		"z":  "asdada",
		"a":  100,
		"b":  123131,
		"aa": 123123.123131232113,
		"bb": 1.5,
		"jh": fixtures.VersionOneTwoThree,
		"kl": "1.5",
		"u":  map[string]any{fixtures.AttrPlan: fixtures.PlanPro, age: 31},
	}
}

// BenchmarkNewEvaluator measures construction only (parse and validate).
func BenchmarkNewEvaluator(b *testing.B) {
	rule := strings.Join(benchConditions(), orOperator)

	b.ReportAllocs()

	for range b.N {
		newBenchEvaluator(b, rule)
	}
}

// BenchmarkEvaluate measures the one-shot Evaluate helper.
func BenchmarkEvaluate(b *testing.B) {
	benchInput := newBenchInput()
	rule := strings.Join(benchConditions(), orOperator)
	checkBenchProcess(b, rule, benchInput, false)
	b.ReportAllocs()
	b.ResetTimer()

	for range b.N {
		parser.Evaluate(rule, benchInput)
	}
}

// BenchmarkNewEvaluatorFirstProcess measures a new evaluator plus its first
// Process call, i.e. what any one-use evaluator pays.
func BenchmarkNewEvaluatorFirstProcess(b *testing.B) {
	benchInput := newBenchInput()
	rule := strings.Join(benchConditions(), orOperator)
	checkBenchProcess(b, rule, benchInput, false)
	b.ReportAllocs()
	b.ResetTimer()

	for range b.N {
		ev := newBenchEvaluator(b, rule)

		_, err := ev.Process(benchInput)
		if err != nil {
			require.NoError(b, err)
		}
	}
}

// TestBenchmarkVersionRule checks that the bare semver constant used by
// BenchmarkProcess/Version goes through the semver comparison.
func TestBenchmarkVersionRule(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		jh        string
		want      bool
		wantDebug bool
	}{
		{name: "semver ordering", jh: "1.10.0", want: true},
		{name: "not a semver", jh: fixtures.UserKeyAbc, wantDebug: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ev, err := parser.NewEvaluator(jhGtOneTwoZero)
			require.NoError(t, err)
			got, debug, err := ev.ProcessDebug(map[string]any{"jh": tt.jh})
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
			assert.Equal(t, tt.wantDebug, debug != nil, debugError)
		})
	}
}

// TestBenchmarkRules checks that the rules built for the logical expression
// benchmarks are accepted by the strict parser and evaluate the benchmark input
// to false (every condition is walked) without an error or debug error.
func TestBenchmarkRules(t *testing.T) {
	benchInput := newBenchInput()

	t.Parallel()

	tests := []struct {
		name string
		rule string
	}{
		{name: "logical", rule: logicalRule(benchConditions(), 0)},
		{name: fixtures.NestedKey, rule: logicalRule(benchConditions(), 3)},
		{name: "big", rule: bigRule()},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ev, err := parser.NewEvaluator(tt.rule)
			require.NoError(t, err)
			got, debug, err := ev.ProcessDebug(benchInput)
			require.NoError(t, err)
			assert.False(t, got)
			assert.Nil(t, debug)
		})
	}
}

// BenchmarkComplexProcess measures one Process call of a complex query, as a staged rollout writes it, for a context
// that matches and one that does not.
func BenchmarkComplexProcess(b *testing.B) {
	eval, err := parser.NewEvaluator(complexQuery())
	require.NoError(b, err)

	for _, tt := range []struct {
		items map[string]any
		name  string
	}{{name: benchProbeHit, items: complexMatch()}, {name: benchProbeMiss, items: complexMiss()}} {
		b.Run(tt.name, func(b *testing.B) {
			b.ReportAllocs()

			for range b.N {
				//nolint:errcheck // benchmark measures steady-state call
				_, _ = eval.Process(tt.items)
			}
		})
	}
}

// BenchmarkComplexCompile measures NewEvaluator for the same query.
func BenchmarkComplexCompile(b *testing.B) {
	query := complexQuery()

	b.ReportAllocs()

	for range b.N {
		_, err := parser.NewEvaluator(query)
		require.NoError(b, err)
	}
}

// complexQuery is a rule as a customer-tier staged rollout writes it: nested groups of 3 to 4 terms, a list of 20
// countries, a version, a nested attribute and a negation.
func complexQuery() string {
	countries := `["us","gb","de","fr","es","it","nl","be","se","no","dk","fi","pl","cz","at","ch","ie","pt","gr","hu"]`

	return `(country in ` + countries + ` and plan eq "enterprise" and appVersion ge 2.3.0) or ` +
		`(email ew "@example.com" and not (beta eq true)) or ` +
		`(age gt 18 and age lt 65 and signupDate gt "2024-01-01") and ` +
		`not (plan eq "banned" or country in ["kp","ir","sy"]) and ` +
		`(user.address.country eq "FR" or user.profile.tier in ["gold","platinum","vip"])`
}

func complexMatch() map[string]any {
	return map[string]any{
		attrCountry: "fr", attrPlan: "enterprise", attrAppVersion: "2.4.1", "email": "bob@example.com",
		attrBeta: false, attrAge: 30, "signupDate": "2025-03-01",
		attrUser: map[string]any{attrAddress: map[string]any{attrCountry: "FR"}},
	}
}

func complexMiss() map[string]any {
	return map[string]any{
		attrCountry: "jp", attrPlan: "banned", attrAppVersion: versionOneZero, "email": "bob@other.org",
		attrBeta: true, attrAge: 10, "signupDate": "2020-01-01",
		attrUser: map[string]any{attrAddress: map[string]any{attrCountry: "JP"}},
	}
}

func inBenchSizes() []int { return []int{8, 16, 32, 64, 1000, 10000, 300000} }

func inBenchList(kind string, n int) string {
	parts := make([]string, n)
	for i := range parts {
		if kind == str {
			parts[i] = `"user-` + strconv.Itoa(i) + `"`
		} else {
			parts[i] = strconv.Itoa(i)
		}
	}

	return "[" + strings.Join(parts, ", ") + "]"
}

// BenchmarkIn measures one Process call on a compiled evaluator for IN and
// NOT IN, with the looked-up value present (hit) and absent (miss). The hit
// is the last element, the worst case for a linear scan.
func BenchmarkIn(b *testing.B) {
	for _, kind := range []string{str, fixtures.IntType} {
		for _, size := range inBenchSizes() {
			list := inBenchList(kind, size)
			hit, miss := inBenchProbes(kind, size)

			for _, operator := range []string{"in", "not in"} {
				rule := "x " + operator + " " + list
				if operator == "not in" {
					rule = "not (x in " + list + ")"
				}

				eval := newBenchEvaluator(b, rule)

				for _, probe := range []struct {
					val  any
					name string
				}{{name: "hit", val: hit}, {name: "miss", val: miss}} {
					name := fmt.Sprintf(
						"%s/%s/%s/n=%d",
						kind,
						strings.ReplaceAll(operator, " ", ""),
						probe.name,
						size,
					)
					benchProcess(b, name, eval, map[string]any{"x": probe.val})
				}
			}
		}
	}
}

// inBenchProbes returns the value of the list that is looked up last (the hit) and one that is not in it.
func inBenchProbes(kind string, size int) (any, any) {
	if kind == str {
		return "user-" + strconv.Itoa(size-1), "nobody"
	}

	return size - 1, -1
}

// benchProcess compiles the evaluator with one call, then benchmarks Process on the input.
func benchProcess(b *testing.B, name string, eval *parser.Evaluator, input map[string]any) {
	b.Helper()

	_, err := eval.Process(input) // compile
	require.NoError(b, err)

	b.Run(name, func(b *testing.B) {
		b.ReportAllocs()

		for range b.N {
			_, procErr := eval.Process(input)
			if procErr != nil {
				require.NoError(b, procErr)
			}
		}
	})
}

// BenchmarkInCompile measures NewEvaluator plus the first Process call, which
// is when the rule is compiled (and the hash set built, if any).
func BenchmarkInCompile(b *testing.B) {
	for _, kind := range []string{str, fixtures.IntType} {
		for _, size := range inBenchSizes() {
			rule := xIn + inBenchList(kind, size)

			input := map[string]any{"x": -1}
			if kind == str {
				input["x"] = "nobody"
			}

			b.Run(fmt.Sprintf("%s/n=%d", kind, size), func(b *testing.B) {
				b.ReportAllocs()

				for range b.N {
					_, err := newBenchEvaluator(b, rule).Process(input)
					if err != nil {
						require.NoError(b, err)
					}
				}
			})
		}
	}
}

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

		//nolint:errcheck // benchmark measures steady-state call
		_, _ = eval.Process(input)

		b.Run(tt.name, func(b *testing.B) {
			b.ReportAllocs()

			for range b.N {
				//nolint:errcheck // benchmark measures steady-state call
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
						//nolint:errcheck // benchmark measures steady-state call
						_, _ = eval.Process(input)
					}
				})
			}
		}
	}
}

func BenchmarkProcessSegments(b *testing.B) {
	items := map[string]any{attrTargetingKey: "alice", attrEmail: "a@b.c"}

	benches := []struct {
		name   string
		rule   string
		states []parser.SegmentState
	}{
		{
			name:   "one term",
			rule:   `targetingKey in segment("beta")`,
			states: []parser.SegmentState{parser.SegmentMember},
		},
		{
			name:   "include and exclude",
			rule:   `targetingKey in segment("beta") and not (email in segment("churned"))`,
			states: []parser.SegmentState{parser.SegmentMember, parser.SegmentNotMember},
		},
	}

	for _, bench := range benches {
		b.Run(bench.name, func(b *testing.B) {
			evaluator, err := parser.NewEvaluator(bench.rule)
			require.NoError(b, err)

			b.ReportAllocs()
			b.ResetTimer()

			for b.Loop() {
				//nolint:errcheck // benchmark measures steady-state call
				_, _ = evaluator.ProcessSegments(items, bench.states)
			}
		})
	}
}

// retainedHeapKiB reports the heap (KiB) kept by an evaluator after one Process
// call and three GCs, and the evaluator itself. It reads process-wide memory
// statistics, so it is only meaningful in a benchmark, which runs alone.
func retainedHeapKiB(tb testing.TB, rule string) (float64, *parser.Evaluator) {
	tb.Helper()
	//nolint:revive // forced GC before capturing baseline MemStats for retained heap measurement
	runtime.GC()

	var memBefore, memAfter runtime.MemStats
	runtime.ReadMemStats(&memBefore)

	eval, err := parser.NewEvaluator(rule)
	require.NoError(tb, err)
	_, err = eval.Process(map[string]any{})
	require.NoError(tb, err)

	for range 3 {
		//nolint:revive // forces GC passes before measuring retained heap MemStats
		runtime.GC()
	}

	runtime.ReadMemStats(&memAfter)

	grown := int64(min(memAfter.HeapAlloc, math.MaxInt64)) - int64(min(memBefore.HeapAlloc, math.MaxInt64))

	return float64(grown) / 1024, eval
}

// BenchmarkInSetHeap reports the heap a compiled list keeps after NewEvaluator, one
// Process call and three GCs. The figure includes the rule text if the
// evaluator retains it.
func BenchmarkInSetHeap(b *testing.B) {
	benches := []struct {
		name string
		rule string
	}{
		{name: "str1k", rule: sIn + seqStrs(1000)},
		{name: "int1k", rule: nIn + seqInts(1000)},
		{name: "str300k", rule: sIn + seqStrs(300000)},
		{name: "int300k", rule: nIn + seqInts(300000)},
	}
	for _, bench := range benches {
		b.Run(bench.name, func(b *testing.B) {
			var (
				kib  float64
				eval *parser.Evaluator
			)
			for range b.N {
				kib, eval = retainedHeapKiB(b, bench.rule)
			}

			b.ReportMetric(kib, "retained-KiB")
			b.ReportMetric(float64(len(bench.rule))/1024, "rule-text-KiB")
			runtime.KeepAlive(eval)
		})
	}
}

// BenchmarkNewEvaluatorPath measures the compile of one condition by the number of segments of its attribute path.
func BenchmarkNewEvaluatorPath(b *testing.B) {
	for _, segments := range []int{1, 8, parser.MaxPathDepth} {
		rule := strings.Repeat("a.", segments-1) + "a pr"

		b.Run(strconv.Itoa(segments)+"-segments", func(b *testing.B) {
			b.ReportAllocs()

			for range b.N {
				newBenchEvaluator(b, rule)
			}
		})
	}
}
