package parser_test

import (
	"errors"
	"fmt"
	"math"
	"math/big"
	"math/rand"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/rules/parser"
	"github.com/blackbirdworks/semaphore/rules/parser/internal/reference"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

const (
	age                    = "age"
	callD                  = "call %d"
	zeroVersion            = "0.0.0"
	negativeVersion        = "-0.5"
	versionTenTwentyThirty = "10.20.30"
	prereleaseVersion      = "1.2.3-alpha"
	buildMetadataVersion   = "1.2.3+build.5"
	overflowVersion        = "1.5e999"
	versionTwoFive         = "2.5"
	overflowInteger        = "99999999999999999999"
	floats                 = "floats"
	hello                  = `"hello"`
	intsName               = "ints"
	stringsName            = "strings"
	unicodeEscapeA         = `"\u0041"`
	waitWhat               = `"wait what"`
	uPlanEqProAnd          = `u.plan eq "pro" and u.age gt 18`
	xInOneTwo              = `x in [1, 2]`
	yInOneToThree          = `y in [1, 2, 3]`
)

// randomRuleCount is the number of seeded random rules in the differential
// run (a tenth of it with -short).
const randomRuleCount = 2000

const (
	// maxErrorLen is the longest error text of a rule: the text quotes at most a few dozen bytes of it.
	maxErrorLen = 1000
)

const (
	compiledName = "compiled"
	visitorName  = "visitor"
)

type (
	diffKV    = map[string]any
	diffGroup struct {
		name   string
		rules  []string
		inputs []diffKV
	}
)

type testStringer struct{ s string }

func (s testStringer) String() string { return s.s }

func TestEvaluatorProcess(t *testing.T) {
	t.Parallel()

	tests := []struct {
		run  func(t *testing.T)
		name string
	}{
		{name: "differential", run: testProcessDifferential},
		{name: "zero value evaluator", run: testProcessZeroValue},
		{name: "debug error does not leak rule lists", run: testProcessDoesNotLeakRuleConstants},
		{name: "operand error does not leak rule lists", run: testProcessDoesNotLeakRuleConstantsViaOperandErrors},
		{name: "fresh error per call", run: testProcessErrorIdentity},
		{name: "concurrent", run: testProcessConcurrent},
		{name: "concurrent first call", run: testProcessConcurrentFirstCall},
		{name: "version fast path", run: testProcessVersionFastPath},
		{name: "no stale debug error", run: testProcessDebugErrIsOfTheCall},
		{name: "concurrent append to a stale list", run: testProcessConcurrentStaleList},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			tt.run(t)
		})
	}
}

// testProcessDifferential compares the compiled evaluator, fresh and reused,
// and Evaluate against the visitor over a broad rule and input corpus.
func testProcessDifferential(t *testing.T) {
	t.Helper()

	inputs := differentialInputs()
	groups := buildAttrDifferentialGroups(inputs)
	groups = append(groups, buildVersionDifferentialGroup(), buildCombinationDifferentialGroup(inputs))
	groups = append(groups, buildRandomDifferentialGroups()...)
	runDifferentialGroups(t, groups)
}

func differentialInputs() []diffKV {
	return []diffKV{
		{},
		nil,
		{
			"i":   5,
			"i64": int64(7),
			"i32": int32(3),
			"f":   2.5,
			"s":   "Hello",
			"b":   true,
			"n":   nil,
			"v":   fixtures.VersionOneTwoThree,
			"l":   []int{1, 2},
			"m":   diffKV{"k": "v"},
			"bad": dottedName,
			"u": diffKV{
				fixtures.AttrPlan: fixtures.PlanPro,
				age:               31,
				"n":               nil,
				"deep":            diffKV{"x": 1, "s": fixtures.UserKeyAbc, "o": diffKV{}},
			},
			str:        "5",
			"stringer": fmt.Stringer(nil),
			"e":        "",
			"nilmap":   diffKV(nil),
			"nm":       map[string]string{"a": "b"},
			"st":       testStringer{"HELLO"},
			"f32":      float32(1.5),
			"esc":      "a\"b",
			"uni":      "A",
			"r":        deepMap(12),
			"q":        deepMap(20),
		},
		{"i": "text", "f": "text", "s": 12, "b": trueText, "v": 5, "u": "notamap", "u2": 3.5},
	}
}

func buildAttrDifferentialGroups(inputs []diffKV) []diffGroup {
	ops := []string{"eq", "==", "ne", "!=", "gt", ">", "lt", "<", "ge", ">=", "le", "<=", "co", "sw", "ew", "in", "IN"}
	attrs := differentialAttrNames()
	values := differentialRuleValues()

	groups := make([]diffGroup, 0, len(attrs))
	for _, attr := range attrs {
		rules := make([]string, 0, 2+len(values)*len(ops))
		rules = append(rules, attr+" pr", "not ("+attr+" pr)")

		for _, op := range ops {
			for _, v := range values {
				rules = append(rules, fmt.Sprintf("%s %s %s", attr, op, v))
			}
		}

		groups = append(groups, diffGroup{name: "attr/" + attr, rules: rules, inputs: inputs})
	}

	return groups
}

func differentialAttrNames() []string {
	return []string{
		"i",
		"i64",
		"i32",
		"f",
		"s",
		"b",
		"n",
		"v",
		"l",
		"m",
		"missing",
		str,
		"e",
		"u.plan",
		"u.age",
		"u.n",
		"u.deep.x",
		"u.deep.s",
		"u.deep.o.z",
		"u.missing.y",
		"missing.a.b",
		"u2.a",
		"i.x",
		"nilmap.a",
		"nm.a",
		"st",
		"f32",
		"esc",
		"uni",
		"r.r.r.r.r.z",
		"r.r.r.r.r.r.n.x",
	}
}

func differentialRuleValues() []string {
	return []string{
		`1`,
		`-3`,
		`5`,
		`0`,
		`1e3`,
		`-2E+1`,
		`2E+1`,
		`"a\"b"`,
		unicodeEscapeA,
		`"\\"`,
		versionTwoFive,
		negativeVersion,
		`1.0e2`,
		hello,
		`"HELLO"`,
		`""`,
		`"1.2.4"`,
		fixtures.VersionOneTwoThree,
		`0.0.1`,
		trueText,
		`false`,
		fixtures.NullLiteral,
		`[1, 2, 3]`,
		`[5]`,
		`[1.5, 2.5]`,
		`[2.5]`,
		`["a", "hello"]`,
		`["x"]`,
		overflowInteger,
		`[1, 99999999999999999999]`,
		`[99999999999999999999, 2]`,
		`1e999`,
		overflowVersion,
		`[1.5, 1.5e999]`,
		`[1.5e999]`,
	}
}

func buildCombinationDifferentialGroup(inputs []diffKV) diffGroup {
	// combinations: stale state after errors and aborted paths, short circuits.
	combinations := []string{
		`i eq 1 or s eq "hello"`,
		`i in [1, 2] or i in [5]`,
		`s in ["a"] or s in ["Hello"]`,
		`f in [1.5] or f in [2.5]`,
		`i in [1] or s in ["a"]`,
		`i in [1] or f in [2.5] or s in ["a", "b"]`,
		`u.deep.x eq 2 or i eq 5`,
		// failed paths whose last step is missing leave entries on the
		// attribute stack; repeated, they push it past its inline size
		`r.r.n.x eq 1 or r.r.n.x eq 1 or r.r.n.x eq 1 or r.r.n.x eq 1 or r.z eq 1`,
		`r.r.n.x eq 1 or r.r.n.x eq 1 or r.r.n.x eq 1 or r.r.n.x eq 1 or r.r.z pr or r.z eq 1 or i eq 5`,
		`r.r.r.n.x pr or r.r.r.n.x pr or r.r.r.n.x pr or r.z eq 0 or r.r.z eq 0`,
		`r.r.r.r.r.r.r.n.x eq 1 or r.r.r.r.r.r.z eq 1 or r.z pr`,
		`r.r.r.r.r.r.r.z eq 0 and r.r.r.r.r.r.r.r.r.z eq 0`,
		// a spilled stack that was cleared must not hand back old spilled
		// entries when it spills again (r and q differ at every level)
		`r.r.r.r.r.r.z eq 0 or q.r.r.r.r.r.z eq 15`,
		`r.r.r.r.r.r.z eq 0 or r.r.r.r.r.r.r.z eq 0 or r.r.r.r.r.r.r.r.z eq 1 or q.r.r.r.r.r.r.r.z eq 13`,
		`u.deep.x eq 2 or u.plan eq "pro"`,
		`u.deep.x eq 1 and u.deep.s eq "ABC"`,
		`u.deep.x eq 2 or u.deep.o.z pr or i pr`,
		`u.deep.o.z eq 1 or u.deep.x eq 2 or i pr`,
		`u.missing.y.z eq 1 or i pr`,
		`u.missing.y.z eq 1 or u.plan eq "pro"`,
		`missing.a.b.c eq 1 or i eq 5 or s eq "hello"`,
		`i.a.b eq 1 or i eq 5`,
		`i eq 1 and s eq "hello"`,
		`i eq 5 and s eq "hello"`,
		`not (i eq 5)`,
		`NOT (i eq 5 or f gt 1)`,
		`(i eq 5)`,
		`((i eq 5) and (s eq "hello" or b eq true))`,
		uPlanEqProAnd,
		`u.missing.y eq 1 or x pr`,
		`u.missing.y eq 1 or i eq 5`,
		`u.missing.y eq 1 or u.plan eq "pro"`,
		`missing.a.b pr or i pr`,
		`missing.a.b pr or missing pr`,
		`u.n.x eq 1 or i pr`,
		`i.x pr or s eq "hello"`,
		`i eq 99999999999999999999 or i pr`,
		`i eq 99999999999999999999 or s eq "hello"`,
		`i in [1, 99999999999999999999] or f in [1.5, 2.5]`,
		`i in [1, 99999999999999999999] or s in ["a"]`,
		`i in [1, 99999999999999999999] or i in [5]`,
		`i in [1, 99999999999999999999] or i in [5, 6]`,
		`i in [99999999999999999999] or i in [5, 6]`,
		`i in [99999999999999999999] or i eq 5`,
		`f in [1.5, 1.5e999] or s in ["a"]`,
		`f in [1.5, 1.5e999] or f in [1.5]`,
		`i gt "a" or s eq 5`,
		`b gt true or s eq "hello"`,
		`n eq null and missing eq null`,
		`n ne null or s co "ell"`,
		`i eq 1 or i eq 2 or i eq 3 or i eq 5`,
		`(i eq 1 or i eq 2) and (s eq "nope" or f > 1)`,
		yInOneToFive,
		`z in ["abcd", "efghijkl", "asdada"]`,
		`(aa == 123123131.1232313131312312 or bb == 1231.1312313123123131231)`,
		`(jh gt "1.2.3" or kl le "1.4.56")`,
		`v gt 1.2.0`,
		`v lt 1.2.0 or v eq 1.2.3`,
		`bad eq 1.2.3`,
		`  i   eq   5  `,
		"i eq 5\nor s eq \"x\"",
		`x eq`,
		``,
	}

	return diffGroup{name: "combinations", rules: combinations, inputs: inputs}
}

func buildVersionDifferentialGroup() diffGroup {
	// versions: the compiled path pre-parses valid rule versions and parses
	// plain left versions without semver.Make; invalid rule versions keep
	// VersionOperation.
	versionRules := make([]string, 0, 14*len(versionRuleValues())+3)
	for _, op := range []string{"eq", "==", "ne", "!=", "gt", ">", "lt", "<", "ge", ">=", "le", "<=", "co", "in"} {
		for _, v := range versionRuleValues() {
			versionRules = append(versionRules, fmt.Sprintf("v %s %s", op, v))
		}
	}

	versionRules = append(versionRules,
		`v gt 1.2.0 and w lt 2.0.0`,
		`v gt 99999999999999999999.0.0 or w lt 2.0.0`,
		`v eq 1.2.3 or missing gt 1.0.0`,
	)
	versionInputs := make([]diffKV, 0, 2+len(versionLeftValues()))

	versionInputs = append(versionInputs, nil, diffKV{})
	for _, left := range versionLeftValues() {
		versionInputs = append(versionInputs, diffKV{"v": left, "w": left})
	}

	return diffGroup{name: "versions", rules: versionRules, inputs: versionInputs}
}

func buildRandomDifferentialGroups() []diffGroup {
	rnd := rand.New(rand.NewSource(1))

	count := randomRuleCount
	if testing.Short() {
		count = randomRuleCount / 10
	}

	randRules := make([]string, 0, count)
	for len(randRules) < count {
		randRules = append(randRules, genRule(rnd, 4))
	}

	randInputs := make([]diffKV, 0, 8)

	randInputs = append(randInputs, nil)
	for range 7 {
		randInputs = append(randInputs, genMap(rnd, 3))
	}
	// chunks run in parallel; one sequential group dominated the run time
	const chunk = 250

	groups := make([]diffGroup, 0, (len(randRules)+chunk-1)/chunk)
	for start := 0; start < len(randRules); start += chunk {
		end := min(start+chunk, len(randRules))
		groups = append(
			groups,
			diffGroup{name: fmt.Sprintf("random/%d", start), rules: randRules[start:end], inputs: randInputs},
		)
	}

	return groups
}

func runDifferentialGroups(t *testing.T, groups []diffGroup) {
	t.Helper()

	for _, tt := range groups {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			for _, rule := range tt.rules {
				assertAgreesWithVisitor(t, rule, tt.inputs, true)
			}
		})
	}
}

// versionRuleValues are rule versions; the overflowing ones are lexed as
// versions but rejected by semver.Make.
func versionRuleValues() []string {
	return []string{
		fixtures.VersionOneTwoThree, zeroVersion, versionTenTwentyThirty, prereleaseVersion, `1.2.3-alpha.1`, `1.2.3-0`,
		`1.2.3-rc.1+b`,
		buildMetadataVersion, `1.2.3+-`, `1.2.3--x`,
		`99999999999999999999.0.0`, `1.99999999999999999999.0`, `1.2.99999999999999999999`,
		`1.2.3-99999999999999999999`, `"1.2.3"`,
	}
}

// versionLeftValues are object values compared against rule versions.
func versionLeftValues() []any {
	return []any{
		fixtures.VersionOneTwoThree,
		"1.2.4",
		"1.2.2",
		zeroVersion,
		versionTenTwentyThirty,
		fixtures.VersionTwoZeroZero,
		"1.10.0",
		prereleaseVersion,
		"1.2.3-alpha.1",
		"1.2.3-beta",
		"1.2.3-0",
		"1.2.3-rc.1+x",
		buildMetadataVersion,
		"1.2.3+other",
		"1.2.3+",
		"1.2.3+a..b",
		"1.2.3+a_b",
		"1.2.3+a+b",
		"v1.2.3",
		"1.2",
		"1.2.3.4",
		"01.2.3",
		"1.02.3",
		"1.2.03",
		"1.2.3-01",
		"",
		" 1.2.3",
		"1.2.3 ",
		"99999999999999999999.0.0",
		"1.2.99999999999999999999",
		"1..3",
		"1.2.",
		".2.3",
		"1.2.3-",
		"x.y.z",
		"1.2.٣",
		5,
		1.5,
		true,
		nil,
		[]string{fixtures.VersionOneTwoThree},
		testStringer{fixtures.VersionOneTwoThree},
	}
}

// deepMap returns depth nested maps: each level has "r", the next level,
// and "z", its depth.
func deepMap(depth int) map[string]any {
	m := map[string]any{"z": depth}
	if depth > 0 {
		m["r"] = deepMap(depth - 1)
	}

	return m
}

func fuzzAttrs() []string {
	return []string{"a", "b", "c", "x", "n", "s"}
}

func fuzzVals() []string {
	return []string{
		`1`,
		`-3`,
		`0`,
		`5`,
		`1e3`,
		`-2E+1`,
		versionTwoFive,
		negativeVersion,
		`1.0e2`,
		overflowVersion,
		hello,
		`"HeLLo"`,
		`""`,
		`"A"`,
		`"a\"b"`,
		unicodeEscapeA,
		`"1.2.3"`,
		fixtures.VersionOneTwoThree,
		`1.2.3-alpha+b`,
		trueText,
		`false`,
		fixtures.NullLiteral,
		overflowInteger,
		`-99999999999999999999`,
	}
}

func fuzzOps() []string {
	return []string{"eq", "ne", "gt", "lt", "ge", "le", "co", "sw", "ew", "in", "==", "!=", ">", "<", ">=", "<="}
}

func genPath(r *rand.Rand) string {
	parts := make([]string, 1+r.Intn(4))
	for i := range parts {
		parts[i] = fuzzAttrs()[r.Intn(len(fuzzAttrs()))]
	}

	return strings.Join(parts, ".")
}

func genList(r *rand.Rand) string {
	var pool []string

	switch r.Intn(3) {
	case 0:
		pool = []string{"1", "2", "5", "0", overflowInteger}
	case 1:
		pool = []string{"1.5", versionTwoFive, negativeVersion, overflowVersion, "1.0"}
	default:
		pool = []string{`"a"`, hello, `""`, `"x"`, unicodeEscapeA}
	}

	el := make([]string, 1+r.Intn(4))
	for i := range el {
		el[i] = pool[r.Intn(len(pool))]
	}

	return "[" + strings.Join(el, ", ") + "]"
}

func genRule(r *rand.Rand, depth int) string {
	if depth <= 0 || r.Intn(3) == 0 {
		if r.Intn(5) == 0 {
			return genPath(r) + " pr"
		}

		v := fuzzVals()[r.Intn(len(fuzzVals()))]
		if r.Intn(3) == 0 {
			v = genList(r)
		}

		return genPath(r) + " " + fuzzOps()[r.Intn(len(fuzzOps()))] + " " + v
	}

	switch r.Intn(4) {
	case 0:
		return "(" + genRule(r, depth-1) + ")"
	case 1:
		return "not (" + genRule(r, depth-1) + ")"
	case 2:
		return genRule(r, depth-1) + " and " + genRule(r, depth-1)
	default:
		return genRule(r, depth-1) + orOperator + genRule(r, depth-1)
	}
}

// genVal draws one value: a scalar, a composite or a nested map. The draws of r are fixed per seed.
func genVal(r *rand.Rand, depth int) any {
	choice := r.Intn(16)

	if v, ok := genScalar(r, choice); ok {
		return v
	}

	if v, ok := genComposite(choice); ok {
		return v
	}

	if depth <= 0 {
		return "leaf"
	}

	return genMap(r, depth-1)
}

// genScalar returns the scalar of choice, false when choice is not one of them.
func genScalar(r *rand.Rand, choice int) (any, bool) {
	switch choice {
	case 0:
		return nil, true
	case 1:
		return r.Intn(6), true
	case 2:
		return int64(r.Intn(6)), true
	case 3:
		return int32(min(max(r.Intn(6), math.MinInt32), math.MaxInt32)), true
	case 4:
		return 2.5, true
	case 5:
		return "hello", true
	case 6:
		return fixtures.VersionOneTwoThree, true
	case 7:
		return true, true
	case 12:
		return float32(1.5), true
	}

	return nil, false
}

// genComposite returns the composite value of choice, false when choice is not one of them.
func genComposite(choice int) (any, bool) {
	switch choice {
	case 8:
		return []int{1, 2}, true
	case 9:
		return testStringer{"HELLO"}, true
	case 10:
		return map[string]any(nil), true
	case 11:
		return map[string]string{"a": "b"}, true
	}

	return nil, false
}

func genMap(r *rand.Rand, depth int) map[string]any {
	res := map[string]any{}

	for _, a := range fuzzAttrs() {
		if r.Intn(3) != 0 {
			res[a] = genVal(r, depth)
		}
	}

	return res
}

func testProcessZeroValue(t *testing.T) {
	t.Helper()

	tests := []struct {
		items map[string]any
		name  string
	}{
		{name: "nil items"},
		{name: "items", items: map[string]any{"x": 1}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			wantErr := reference.Evaluate(nil, tt.items).Err

			ev := &parser.Evaluator{}
			got, debug, err := ev.ProcessDebug(tt.items)
			assert.False(t, got)
			assert.Equal(t, errString(wantErr), errString(err))
			assert.Nil(t, debug)
		})
	}
}

func testProcessDoesNotLeakRuleConstants(t *testing.T) {
	t.Helper()

	tests := []struct {
		bad    map[string]any
		mutate func(t *testing.T, rule any)
		probe  map[string]any
		name   string
		rule   string
		want   bool
	}{
		{
			name: intsName,
			rule: xInOneTwo,
			bad:  map[string]any{"x": str},
			mutate: func(t *testing.T, r any) {
				t.Helper()

				s, ok := r.([]int)
				require.True(t, ok)

				s[0] = 42
			},
			probe: map[string]any{"x": 42},
		},
		{
			name: floats,
			rule: `x in [1.5, 2.5]`,
			bad:  map[string]any{"x": str},
			mutate: func(t *testing.T, r any) {
				t.Helper()

				s, ok := r.([]float64)
				require.True(t, ok)

				s[0] = 42
			},
			probe: map[string]any{"x": 42.0},
		},
		{
			name: stringsName,
			rule: `x in ["a", "b"]`,
			bad:  map[string]any{"x": 5},
			mutate: func(t *testing.T, r any) {
				t.Helper()

				s, ok := r.([]string)
				require.True(t, ok)

				s[0] = fixtures.PlaceholderZzz
			},
			probe: map[string]any{"x": fixtures.PlaceholderZzz},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			eval, err := parser.NewEvaluator(tt.rule)
			require.NoError(t, err)
			_, ne, err := eval.ProcessDebug(tt.bad)
			require.NoError(t, err)
			require.NotNil(t, ne)
			tt.mutate(t, ne.Vals["rule_operand"])
			//nolint:errcheck // test inspects evaluation result or debug trace directly
			got, _ := eval.Process(tt.probe)
			assert.Equal(t, tt.want, got, "rule constant was mutated through the debug error")
		})
	}
}

func testProcessErrorIdentity(t *testing.T) {
	t.Helper()

	tests := []struct {
		name string
		rule string
	}{
		{name: "long overflow", rule: `x eq 99999999999999999999`},
		{name: "int list overflow", rule: `x in [1, 99999999999999999999]`},
		{name: "double list overflow", rule: `x in [1.5, 1.5e999]`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ev, err := parser.NewEvaluator(tt.rule)
			require.NoError(t, err)

			_, err1 := ev.Process(map[string]any{"x": 1})
			_, err2 := ev.Process(map[string]any{"x": 1})

			var ne1, ne2 *strconv.NumError
			require.ErrorAs(t, err1, &ne1)
			require.ErrorAs(t, err2, &ne2)
			require.NotSame(t, ne1, ne2, "the same error value was returned by two calls")
			ne1.Func = "mutated"
			assert.NotEqual(t, "mutated", ne2.Func, "errors share state")
		})
	}
}

func testProcessConcurrent(t *testing.T) {
	t.Helper()

	tests := []struct {
		items map[string]any
		name  string
		rule  string
		want  bool
	}{
		{name: "int in", rule: yInOneToThree, items: map[string]any{"y": 2}, want: true},
		{
			name:  fixtures.NestedKey,
			rule:  uPlanEqProAnd,
			items: map[string]any{"u": map[string]any{fixtures.AttrPlan: fixtures.PlanPro, age: 31}},
			want:  true,
		},
		{name: "debug err", rule: yInOneToThree, items: map[string]any{"y": "s"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			eval, err := parser.NewEvaluator(tt.rule)
			require.NoError(t, err)

			var wg sync.WaitGroup
			for range 8 {
				wg.Go(func() {
					for range 500 {
						got, processErr := eval.Process(tt.items)
						assert.Equal(t, tt.want, got)

						assert.NoError(t, processErr)
					}
				})
			}

			wg.Wait()
		})
	}
}

func testProcessDoesNotLeakRuleConstantsViaOperandErrors(t *testing.T) {
	t.Helper()

	tests := []struct {
		want  any
		items map[string]any
		mut   func(t *testing.T, val any)
		name  string
		rule  string
	}{
		{
			name:  intsName,
			rule:  `x eq [1, 2]`,
			items: map[string]any{"x": 1},
			mut: func(t *testing.T, v any) {
				t.Helper()

				s, ok := v.([]int)
				require.True(t, ok)

				s[0] = 99
			},
			want: []int{1, 2},
		},
		{
			name:  floats,
			rule:  `x eq [1.5, 2.5]`,
			items: map[string]any{"x": 1.0},
			mut: func(t *testing.T, v any) {
				t.Helper()

				s, ok := v.([]float64)
				require.True(t, ok)

				s[0] = 99
			},
			want: []float64{1.5, 2.5},
		},
		{
			name:  stringsName,
			rule:  `x eq ["a", "b"]`,
			items: map[string]any{"x": "a"},
			mut: func(t *testing.T, v any) {
				t.Helper()

				s, ok := v.([]string)
				require.True(t, ok)

				s[0] = fixtures.PlaceholderZzz
			},
			want: []string{"a", "b"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			eval, err := parser.NewEvaluator(tt.rule)
			require.NoError(t, err)
			_, nestedErr, err := eval.ProcessDebug(tt.items)
			require.NoError(t, err)
			require.NotNil(t, nestedErr)

			var eio *parser.InvalidOperandError
			require.ErrorAs(t, nestedErr.Err, &eio)
			tt.mut(t, eio.Val)

			tt.mut(t, nestedErr.Vals["rule_operand"])
			_, ne2, err := eval.ProcessDebug(tt.items)
			require.NoError(t, err)
			require.NotNil(t, ne2)

			var eio2 *parser.InvalidOperandError
			require.ErrorAs(t, ne2.Err, &eio2)
			assert.Equal(t, tt.want, eio2.Val, "later debug error affected")
			assert.Equal(t, tt.want, ne2.Vals["rule_operand"], "later debug error affected")
		})
	}
}

func testProcessConcurrentFirstCall(t *testing.T) {
	t.Helper()

	tests := []struct {
		items map[string]any
		name  string
		rule  string
		want  bool
	}{
		{name: "int in", rule: yInOneToThree, items: map[string]any{"y": 2}, want: true},
		{
			name:  fixtures.NestedKey,
			rule:  uPlanEqProAnd,
			items: map[string]any{"u": map[string]any{fixtures.AttrPlan: fixtures.PlanPro, age: 31}},
			want:  true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			for range 50 {
				eval, err := parser.NewEvaluator(tt.rule)
				require.NoError(t, err)

				var wg sync.WaitGroup

				start := make(chan struct{})

				for range 16 {
					wg.Go(func() {
						<-start

						got, processErr := eval.Process(tt.items)
						assert.Equal(t, tt.want, got)
						assert.NoError(t, processErr)
					})
				}

				close(start)
				wg.Wait()
			}
		})
	}
}

func testProcessVersionFastPath(t *testing.T) {
	t.Helper()

	tests := []struct {
		rule      string
		wantError string
		want      bool
	}{
		{rule: `v gt 1.2.0`, want: true},
		{rule: `v == 1.2.3-alpha+b`, want: false},
		{rule: `v ne 0.0.0`, want: true},
		{rule: `v le 1.2.3+build`, want: true},
		{rule: `v ge 1.0.0`, want: true},
		{rule: `v < 2.0.0`, want: true},
		{rule: `v eq 1.2.3`, want: true},
		{rule: `v gt 99999999999999999999.0.0`},
		{rule: `v lt 1.2.3-99999999999999999999`},
		{rule: `v co 1.2.3`},
		{rule: `v in 1.2.3`},
	}
	for _, tt := range tests {
		t.Run(tt.rule, func(t *testing.T) {
			t.Parallel()
			// the differential versions group would skip a rule that does not parse
			eval, err := parser.NewEvaluator(tt.rule)
			require.NoError(t, err)

			items := map[string]any{"v": fixtures.VersionOneTwoThree}
			//nolint:errcheck // test inspects evaluation result or debug trace directly
			wantRet, wantErr, _ := visitorProcess(parseTree(t, tt.rule), items)
			assert.Equal(t, tt.want, wantRet, "visitor")

			for call := range 2 {
				got, processErr := eval.Process(items)
				assert.Equal(t, tt.want, got, callD, call)
				assert.Equal(t, errString(wantErr), errString(processErr), callD, call)
			}
		})
	}
}

// testProcessDebugErrIsOfTheCall checks that the debug error is the result of one call and not state of the
// evaluator: a call that has none returns none, after a call that had one, and a call that panics has none.
func testProcessDebugErrIsOfTheCall(t *testing.T) {
	t.Helper()

	bad := map[string]any{"x": 1}

	tests := []struct {
		name    string
		items   map[string]any
		wantErr string
		wantNil bool
	}{
		{name: "clean call", items: map[string]any{"x": "a"}, wantNil: true},
		{name: "empty items", items: map[string]any{}, wantNil: false},
		{
			name:    "panicking call",
			items:   map[string]any{"x": panickingStringer{}},
			wantErr: waitWhat,
			wantNil: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			eval, err := parser.NewEvaluator(`x eq "a"`)
			require.NoError(t, err)

			for round := range 3 {
				//nolint:errcheck // test inspects evaluation result or debug trace directly
				_, first, _ := eval.ProcessDebug(bad)
				require.NotNil(t, first, "round %d: want a debug error", round)

				_, second, secondErr := eval.ProcessDebug(tt.items)
				assert.Equal(t, tt.wantNil, second == nil, "round %d: debug error of the second call", round)

				if tt.wantErr != "" {
					require.EqualError(t, secondErr, tt.wantErr)
				}
			}
		})
	}
}

// testProcessConcurrentStaleList shares one evaluator whose rule leaves the
// compiled five-element list as the stale operand that the next list is
// appended to (the overflowing constant sets an error that skips resetting
// it). Built by append, an uncapped five-element list has room for the two
// appended elements, so without the cap the goroutines would write into the
// shared list. Run with -race.
func testProcessConcurrentStaleList(t *testing.T) {
	t.Helper()

	tests := []struct {
		items map[string]any
		name  string
		rule  string
	}{
		{
			name:  intsName,
			rule:  `a eq 99999999999999999999 or b in [1, 2, 3, 4, 5] or c in [6, 7]`,
			items: map[string]any{"a": 1, "b": 2, "c": 6},
		},
		{
			name:  floats,
			rule:  `a eq 99999999999999999999 or b in [1.5, 2.5, 3.5, 4.5, 5.5] or c in [6.5, 7.5]`,
			items: map[string]any{"a": 1, "b": 2.5, "c": 4.5},
		},
		{
			name:  stringsName,
			rule:  `a eq 99999999999999999999 or b in ["p", "q", "x", "y", "z"] or c in ["v", "w"]`,
			items: map[string]any{"a": 1, "b": "y", "c": "w"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			wantRet, wantErr, wantDebug := visitorProcess(parseTree(t, tt.rule), tt.items)
			eval, err := parser.NewEvaluator(tt.rule)
			require.NoError(t, err)

			var wg sync.WaitGroup
			for range 8 {
				wg.Go(func() {
					for range 200 {
						got, processErr := eval.Process(tt.items)
						if !assert.Equal(t, wantRet, got) ||
							!assert.Equal(t, errString(wantErr), errString(processErr)) {
							return
						}
					}
				})
			}

			wg.Wait()

			//nolint:errcheck // test inspects evaluation result or debug trace directly
			_, debug, _ := eval.ProcessDebug(tt.items)
			assert.Equal(t, errString(wantDebug), debugString(debug), "debug err")
		})
	}
}

// FuzzNewEvaluator: every rule that the grammar accepts compiles. The compiler is the only evaluation path, so a
// rule that parses and is refused with ErrNotCompiled is a bug of the compiler; a rule that is refused for another
// reason is a syntax error. A rule that is accepted evaluates without a panic.
func FuzzNewEvaluator(f *testing.F) {
	for _, seed := range []string{
		`a eq 1`, `a eq "x" and b ne 2.5`, `not (a in [1, 2, 3])`, `a.b.c pr`, `v gt 1.2.3 or w lt 2.0.0`,
		`a co "x" or a sw "y" or a ew "z"`, `a eq true`, `a eq null`, `a in ["x", "y"] and (b gt 3)`,
		`a. b`, `a eq`, `((a eq 1)`, `a in [1, "x"]`, `a eq 99999999999999999999`, `é eq "ü"`,
		// the hostile shapes of the performance run: deep nesting, long paths and lists, strings that hide brackets
		strings.Repeat("(", 300), strings.Repeat("not (", 150) + `a eq 1` + strings.Repeat(")", 150),
		strings.Repeat("a.", 40) + `a eq 1`, `a in [` + strings.Repeat("1,", 600) + `1]`,
		strings.Repeat(`a eq 1 or `, 400) + `a eq 1`, `a eq "` + strings.Repeat("([.,", 100) + `"`,
		`a eq "\"` + strings.Repeat("(", 300), `a eq "\q` + strings.Repeat("(", 300), `a eq "\u12`,
		`a eq '` + strings.Repeat("(", 300), "a eq \"\xed\xa0\x80\x00\"", strings.Repeat(")", 300),
		`a eq 1.2.3-a.b.c.d.e`, `v1.2.3 eq a`, `a eq "X"`, `a.b.c.d.e.f.g.h.i.j.k.l eq 1`,
		// the shapes that went around the scan of the text: paths that the lexer reads whatever their first byte, a
		// junk byte between paths, runs of the bytes that start no token, hyphen runs, and every recursive rule of the
		// grammar a thousand deep with and without parentheses
		"_" + strings.Repeat("a.", 400) + "a pr", ":" + strings.Repeat("a.", 400) + "a pr",
		"." + strings.Repeat("a.", 400) + "a pr", "-" + strings.Repeat("a.", 400) + "a pr",
		"1" + strings.Repeat("a.", 400) + "a pr", strings.Repeat(strings.Repeat("a.", 30)+"$", 26) + "a pr",
		strings.Repeat("_", 1000), strings.Repeat(":", 1000), strings.Repeat(".", 1000), strings.Repeat("$", 1000),
		`a in [` + strings.Repeat("1-", 600) + `1]`, `a eq ` + strings.Repeat("1-", 600) + `1`,
		strings.Repeat("a pr and ", 1000) + "a pr", strings.Repeat("(a pr and ", 1000) + "a pr",
		strings.Repeat("(a.", 1000) + "a pr", `a in [` + strings.Repeat("1.5,", 1000) + `1.5]`,
		`a in [` + strings.Repeat(`"a",`, 1000) + `"a"]`, strings.Repeat(`(a in ["a",`, 1000) + `"a"]`,
		strings.Repeat("\n", 1000), strings.Repeat("( ", 1000) + aEqOne,
	} {
		f.Add(seed)
	}

	contexts := []map[string]any{
		{"a": 1, "b": "x"},
		{"a": "X", "b": 2.5, "v": benchPrereleaseVersion, "w": "v2.0.0"},
		{"a": map[string]any{"b": map[string]any{"c": true}}},
		{},
	}

	f.Fuzz(func(t *testing.T, rule string) {
		evaluator, err := parser.NewEvaluator(rule)
		if err != nil {
			// the error is short whatever the rule, and it is not the text of a panic that the evaluator recovered
			require.Less(t, len(err.Error()), maxErrorLen, "error for %.100q", rule)
			require.NotContains(t, err.Error(), "runtime error", "a panic for %.100q", rule)
		}

		require.NotErrorIs(t, err, parser.ErrNotCompiled, "a rule that parses must compile: %.100q", rule)

		if _, ok := errors.AsType[*parser.LimitError](err); ok {
			// a rule over a limit is refused without being parsed, and its error never quotes it
			require.ErrorIs(t, err, parser.ErrQueryLimit)
			require.Less(t, len(err.Error()), 200)

			return
		}

		// what the limits accept is bounded, so that the parser cannot be made to cost more than they allow
		require.LessOrEqual(t, len(rule), parser.MaxQueryBytes)

		if err != nil || evaluator.HasSegments() {
			return
		}

		for _, ctx := range contexts {
			//nolint:errcheck // test inspects evaluation result or debug trace directly
			_, debug, _ := evaluator.ProcessDebug(ctx)
			if debug != nil {
				_ = debug.Error()
			}
		}
	})
}

// TestEvaluator_ProcessDebug_MissingOperandOfAList checks that the debug error of a list operation on an attribute that
// is missing can be printed: the operand has no type, and the text used to be built from the type of nil, which panics.
func TestEvaluator_ProcessDebug_MissingOperandOfAList(t *testing.T) {
	t.Parallel()

	eval, err := parser.NewEvaluator(`x in [1, 2]`)
	require.NoError(t, err)

	got, debug, err := eval.ProcessDebug(map[string]any{})
	require.NoError(t, err)
	assert.False(t, got)
	require.NotNil(t, debug)
	assert.JSONEq(t, `{"attr_path":"x","err":"Operand <nil> is not the correct type. Expected: int, Actual: <nil>",`+
		`"msg":"operands are not the right value type","object_path_operand":null,"rule_operand":[1,2]}`, debug.Error())
}

// TestFloatOperationOperandErrors pins how operand type errors surface per operator. A mistyped operand
// makes the comparison false for every operator, and the evaluator records a debug error for it
// (Evaluator.LastDebugErr), FloatOperation.LE included (issue #50). Results are identical for every operator.
func TestFloatOperationOperandErrors(t *testing.T) {
	t.Parallel()

	tests := []struct {
		items    map[string]any
		name     string
		rule     string
		want     bool
		wantErr  bool
		wantDebg bool
	}{
		{
			name:     "float ge on a string reports the error",
			rule:     `x ge 1.5`,
			items:    map[string]any{"x": fixtures.UserKeyAbc},
			wantErr:  false,
			wantDebg: true,
		},
		{
			name:     "int le on a string reports the error",
			rule:     `x le 2`,
			items:    map[string]any{"x": fixtures.UserKeyAbc},
			wantDebg: true,
		},
		{
			name:     "float le on a string reports the error",
			rule:     `x le 1.5`,
			items:    map[string]any{"x": fixtures.UserKeyAbc},
			wantDebg: true,
		},
		{
			name:     "not float le on a string is true, with a debug error",
			rule:     `not (x le 1.5)`,
			items:    map[string]any{"x": fixtures.UserKeyAbc},
			want:     true,
			wantDebg: true,
		},
		{
			name:     "not float ge on a string is true, with a debug error",
			rule:     `not (x ge 1.5)`,
			items:    map[string]any{"x": fixtures.UserKeyAbc},
			want:     true,
			wantDebg: true,
		},
		{name: "float le on a number", rule: `x le 1.5`, items: map[string]any{"x": 1.0}, want: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			eval, err := parser.NewEvaluator(tt.rule)
			require.NoError(t, err)

			got, debug, err := eval.ProcessDebug(tt.items)
			if tt.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}

			assert.Equal(t, tt.want, got)
			assert.Equal(t, tt.wantDebg, debug != nil, debugError)
		})
	}
}

func decimalPlusOne(n int) string {
	return new(big.Int).Add(big.NewInt(int64(n)), big.NewInt(1)).String()
}

func decimalMinusOne(n int) string {
	return new(big.Int).Sub(big.NewInt(int64(n)), big.NewInt(1)).String()
}

// TestIntegerLiteralBoundsBothImplementations runs the integer literals around the bounds of int through
// the compiled evaluator and through the original ANTLR visitor: both must return the exact result or an
// error, and never wrap the literal around.
func TestIntegerLiteralBoundsBothImplementations(t *testing.T) {
	t.Parallel()

	maxInt, minInt := strconv.Itoa(math.MaxInt), strconv.Itoa(math.MinInt)

	tests := []struct {
		name    string
		rule    string
		value   int
		want    bool
		wantErr bool
	}{
		{name: "max int", rule: fixtures.QueryXEq + maxInt, value: math.MaxInt, want: true},
		{name: "min int", rule: fixtures.QueryXEq + minInt, value: math.MinInt, want: true},
		{name: "max int + 1", rule: fixtures.QueryXEq + decimalPlusOne(math.MaxInt), value: math.MinInt, wantErr: true},
		{
			name:    "min int - 1",
			rule:    fixtures.QueryXEq + decimalMinusOne(math.MinInt),
			value:   math.MaxInt,
			wantErr: true,
		},
		{name: "uint64 max does not wrap to -1", rule: `x eq 18446744073709551615`, value: -1, wantErr: true},
		{name: "2^32 does not wrap to 0", rule: `x eq 4294967296`, value: 0, want: false},
		{name: "list with max int", rule: `x in [1, ` + maxInt + `]`, value: math.MaxInt, want: true},
		{name: "list with max int + 1", rule: `x in [1, ` + decimalPlusOne(math.MaxInt) + `]`, value: 1, wantErr: true},
		{
			name:    "list with uint64 max does not wrap to -1",
			rule:    `x in [18446744073709551615]`,
			value:   -1,
			wantErr: true,
		},
		{name: "list with 2^32 does not wrap to 0", rule: `x in [4294967296, 5]`, value: 0, want: false},
		{name: "huge list element", rule: `x in [1, 99999999999999999999999999999999999999]`, value: 1, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			items := map[string]any{"x": tt.value}

			ev, err := parser.NewEvaluator(tt.rule)
			require.NoError(t, err)

			compiled, compiledErr := ev.Process(items)
			//nolint:errcheck // test inspects evaluation result or debug trace directly
			visited, visitedErr, _ := visitorProcess(parseTree(t, tt.rule), items)

			if tt.wantErr {
				require.Error(t, compiledErr, compiledName)
				require.Error(t, visitedErr, visitorName)
				assert.False(t, compiled)
				assert.False(t, visited)

				return
			}

			assert.NoError(t, compiledErr, compiledName)
			assert.NoError(t, visitedErr, visitorName)
			assert.Equal(t, tt.want, compiled, compiledName)
			assert.Equal(t, tt.want, visited, visitorName)
		})
	}
}
