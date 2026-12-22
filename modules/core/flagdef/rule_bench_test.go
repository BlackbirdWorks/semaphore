package flagdef_test

import (
	"fmt"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

const (
	groupE   = "group-e"
	language = "language"
)

const (
	keyEqUserOneAnd = `key eq "user-1" and plan eq "pro"`
	someoneElse     = "someone-else"
	targetingKey    = "targeting"
)

// typedLeaf is a struct whose attribute sits at the depth of its nesting: the typed object of a context that the
// segment lookup converts to its JSON form and walks.
type typedLeaf[T any] struct {
	ID T `json:"id"`
}

type typedNest[T any] struct {
	Next T `json:"next"`
}

type wideObject struct {
	Rest map[string]int    `json:"rest"`
	Next typedLeaf[string] `json:"next"`
}

// BenchmarkRuleEvaluate_NikunjyComplex measures the per-call cost of evaluating a
// nikunjy targeting query. Before the parser cache, every call re-parses the query
// via ANTLR; after the cache, parsing happens once per distinct query string.
func BenchmarkRuleEvaluate_NikunjyComplex(b *testing.B) {
	svc := flagdef.NewService()
	rule := flagdef.Rule{
		Name:            new("complex"),
		VariationResult: new("on"),
		Query: new(
			`language eq "ar" and isNewUser eq true and clubsTimeSpent gt 600 ` +
				`and clubsTimeSpent le 3600 and concurrencyLocked eq true and segment eq 0`,
		),
	}
	ctx := ffcontext.NewEvaluationContextBuilder(fixtures.UserKeyOne).
		AddCustom(language, "ar").
		AddCustom("isNewUser", true).
		AddCustom("clubsTimeSpent", 1500).
		AddCustom("concurrencyLocked", true).
		AddCustom("segment", 0).
		Build()

	b.ReportAllocs()
	b.ResetTimer()

	for range b.N {
		//nolint:errcheck // benchmark measures steady-state call
		_, _ = rule.Evaluate(svc, fixtures.UserKeyOne, ctx, fixtures.FlagKeyTest, false)
	}
}

// BenchmarkRuleEvaluate_NikunjyColdAfterGC evaluates many distinct queries, each
// once per round, with garbage collections between rounds. It models a large flag
// configuration where most flags are evaluated less often than the GC runs.
func BenchmarkRuleEvaluate_NikunjyColdAfterGC(b *testing.B) {
	svc := flagdef.NewService()

	const queries = 1000

	rules := make([]flagdef.Rule, queries)
	for i := range rules {
		rules[i] = flagdef.Rule{
			Name:            new(fmt.Sprintf("cold-%d", i)),
			VariationResult: new("on"),
			Query:           new(fmt.Sprintf(`group eq "group-%d"`, i)),
		}
		//nolint:errcheck // benchmark measures steady-state call
		_, _ = rules[i].Evaluate(
			svc,
			fixtures.UserKeyOne,
			ffcontext.NewEvaluationContext(fixtures.UserKeyOne),
			"warm-up",
			false,
		)
	}

	ctx := ffcontext.NewEvaluationContextBuilder(fixtures.UserKeyOne).
		AddCustom(fixtures.AttrGroup, "group-0").
		Build()

	b.ReportAllocs()
	b.ResetTimer()

	for i := range b.N {
		if i%queries == 0 {
			b.StopTimer()
			//nolint:revive // forced double GC before benchmarking cold query compilation
			runtime.GC()
			//nolint:revive // second GC pass clears weak pointers and finalizers before timing
			runtime.GC()
			b.StartTimer()
		}

		//nolint:errcheck // benchmark measures steady-state call
		_, _ = rules[i%queries].Evaluate(svc, fixtures.UserKeyOne, ctx, fixtures.FlagKeyTest, false)
	}
}

// BenchmarkRuleEvaluate_NikunjySimple is a single-predicate variant for comparison.
func BenchmarkRuleEvaluate_NikunjySimple(b *testing.B) {
	svc := flagdef.NewService()
	rule := flagdef.Rule{
		Name:            new("simple"),
		VariationResult: new("on"),
		Query:           new(`language eq "ar"`),
	}
	ctx := ffcontext.NewEvaluationContextBuilder(fixtures.UserKeyOne).
		AddCustom(language, "ar").
		Build()

	b.ReportAllocs()
	b.ResetTimer()

	for range b.N {
		//nolint:errcheck // benchmark measures steady-state call
		_, _ = rule.Evaluate(svc, fixtures.UserKeyOne, ctx, fixtures.FlagKeyTest, false)
	}
}

// BenchmarkRuleEvaluate_NikunjyLargeIn evaluates a rule that targets 400 UUID-length
// user IDs, the shape of a flag that lists individual targets, with a context
// that is not in the list.
func BenchmarkRuleEvaluate_NikunjyLargeIn(b *testing.B) {
	svc := flagdef.NewService()

	users := make([]string, 400)
	for i := range users {
		users[i] = fmt.Sprintf(`"%08d-0000-4000-8000-000000000000"`, i)
	}

	rule := flagdef.Rule{
		Name:            new("large-in"),
		VariationResult: new("on"),
		Query:           new(`userId in [` + strings.Join(users, ", ") + `]`),
	}
	ctx := ffcontext.NewEvaluationContextBuilder(fixtures.UserKeyOne).
		AddCustom("userId", "ffffffff-0000-4000-8000-000000000000").
		Build()

	b.ReportAllocs()
	b.ResetTimer()

	for range b.N {
		//nolint:errcheck // benchmark measures steady-state call
		_, _ = rule.Evaluate(svc, fixtures.UserKeyOne, ctx, fixtures.FlagKeyTest, false)
	}
}

// BenchmarkInternalFlagValue_MultiRule evaluates a flag whose targeting rules all
// carry a query, the last one matching, so every rule reads the evaluation context.
func BenchmarkInternalFlagValue_MultiRule(b *testing.B) {
	benchMultiRule(b, "multi-rule", func(group string) string {
		return `group eq "` + group + `" and plan eq "pro"`
	})
}

// BenchmarkInternalFlagValue_MultiRuleJSONLogic is BenchmarkInternalFlagValue_MultiRule
// with JsonLogic queries, which read the evaluation context as JSON.
func BenchmarkInternalFlagValue_MultiRuleJSONLogic(b *testing.B) {
	benchMultiRule(b, "multi-rule-jsonlogic", func(group string) string {
		return `{"and": [{"==": [{"var": "group"}, "` + group + `"]}, {"==": [{"var": "plan"}, "pro"]}]}`
	})
}

// benchMultiRule evaluates a flag of five rules, the last one matching, with the query that queryOf gives for a group.
func benchMultiRule(b *testing.B, flagKey string, queryOf func(group string) string) {
	b.Helper()

	svc := flagdef.NewService()

	rules := make([]flagdef.Rule, 0, 5)
	for _, group := range []string{"group-a", "group-b", "group-c", "group-d", groupE} {
		rules = append(rules, flagdef.Rule{Query: new(queryOf(group)), VariationResult: new("on")})
	}

	flg := flagdef.InternalFlag{
		Variations: &map[string]*any{
			"on":                  new(any(true)),
			fixtures.VariationOff: new(any(false)),
		},
		Rules:       &rules,
		DefaultRule: &flagdef.Rule{VariationResult: new(fixtures.VariationOff)},
	}
	ctx := ffcontext.NewEvaluationContextBuilder(fixtures.UserKeyOne).
		AddCustom(fixtures.AttrGroup, groupE).
		AddCustom(fixtures.AttrPlan, fixtures.PlanPro).
		AddCustom("region", "eu").
		AddCustom("beta", true).
		Build()
	flagCtx := flagdef.Context{DefaultSdkValue: false, Service: svc}

	b.ReportAllocs()
	b.ResetTimer()

	for range b.N {
		_, _ = flg.Value(flagKey, ctx, flagCtx)
	}
}

// BenchmarkInternalFlagValue_KeyRules evaluates a flag with 1, 4 and 8 rules that each read the targeting key and do
// not match: the key is boxed once for the flag, not once per rule.
func BenchmarkInternalFlagValue_KeyRules(b *testing.B) {
	for _, count := range []int{1, 4, 8} {
		b.Run(strconv.Itoa(count)+"-rules", func(b *testing.B) {
			svc := flagdef.NewService()

			rules := make([]flagdef.Rule, 0, count)
			for i := range count {
				rules = append(rules, flagdef.Rule{
					Query:           new(fmt.Sprintf(`key eq "nomatch-%d"`, i)),
					VariationResult: new("on"),
				})
			}

			flg := flagdef.InternalFlag{
				Variations: &map[string]*any{
					"on":                  new(any(true)),
					fixtures.VariationOff: new(any(false)),
				},
				Rules:       &rules,
				DefaultRule: &flagdef.Rule{VariationResult: new(fixtures.VariationOff)},
			}
			ctx := ffcontext.NewEvaluationContext(fixtures.UserKeyOne)
			flagCtx := flagdef.Context{DefaultSdkValue: false, Service: svc}

			b.ReportAllocs()

			for b.Loop() {
				_, _ = flg.Value("key-rules", ctx, flagCtx)
			}
		})
	}
}

// BenchmarkRuleEvaluate_NikunjySimpleParallel evaluates one query from every P at
// once, the case where concurrent evaluations compete for the cached evaluators.
func BenchmarkRuleEvaluate_NikunjySimpleParallel(b *testing.B) {
	svc := flagdef.NewService()
	rule := flagdef.Rule{
		Name:            new("simple-parallel"),
		VariationResult: new("on"),
		Query:           new(`language eq "ar"`),
	}
	ctx := ffcontext.NewEvaluationContextBuilder(fixtures.UserKeyOne).
		AddCustom(language, "ar").
		Build()

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			//nolint:errcheck // benchmark measures steady-state call
			_, _ = rule.Evaluate(svc, fixtures.UserKeyOne, ctx, fixtures.FlagKeyTest, false)
		}
	})
}

func BenchmarkRuleEvaluate_Percentage(b *testing.B) {
	svc := flagdef.NewService()

	const member = "3f1c1a52-8a5e-4c1e-9d0a-2b7f6c2e9a10"

	tests := []struct {
		percentages map[string]float64
		name        string
	}{
		{
			name:        "2 variations",
			percentages: map[string]float64{varAName: 50, varBName: 50},
		},
		{
			name: "5 variations",
			percentages: map[string]float64{
				varAName: 20, varBName: 20, "varC": 20, "varD": 20, "varE": 20,
			},
		},
	}
	ctx := ffcontext.NewEvaluationContext(member)

	for _, tt := range tests {
		variations := make(map[string]*any, len(tt.percentages))
		for k := range tt.percentages {
			variations[k] = new(any(k))
		}

		flg := &flagdef.InternalFlag{
			Variations:  &variations,
			DefaultRule: &flagdef.Rule{Percentages: &tt.percentages},
		}
		require.NoError(b, flg.IsValid(svc))

		b.Run(tt.name, func(b *testing.B) {
			b.ReportAllocs()

			for b.Loop() {
				//nolint:errcheck // benchmark measures steady-state call
				_, _ = flg.DefaultRule.Evaluate(svc, member, ctx, fixtures.FlagKeyMy, true)
			}
		})
	}
}

func BenchmarkRuleEvaluate_JSONLogic(b *testing.B) {
	svc := flagdef.NewService()
	rule := flagdef.Rule{
		VariationResult: new("on"),
		Query: new(
			`{"and":[{"==":[{"var":"language"},"ar"]},{">":[{"var":"clubsTimeSpent"},600]}]}`,
		),
	}
	ctx := ffcontext.NewEvaluationContextBuilder(fixtures.UserKeyOne).
		AddCustom(language, "ar").
		AddCustom("clubsTimeSpent", 1500).
		Build()

	b.ReportAllocs()

	for b.Loop() {
		//nolint:errcheck // benchmark measures steady-state call
		_, _ = rule.Evaluate(svc, fixtures.UserKeyOne, ctx, fixtures.FlagKeyMy, false)
	}
}

func BenchmarkSegmentRuleEvaluation(b *testing.B) {
	provider := segment.NewMemoryProvider(map[string][]string{"beta": {keyAlice}, segChurned: {"bob"}})

	benches := []struct {
		name  string
		query string
		key   string
	}{
		{name: "plain nikunjy rule (baseline)", query: queryEqAlice, key: keyAlice},
		{name: "bench: nikunjy member", query: nikunjyInclude, key: keyAlice},
		{name: "bench: nikunjy not member", query: nikunjyInclude, key: keyZed},
		{
			name:  "nikunjy include and exclude",
			query: `targetingKey in segment("beta") and not (targetingKey in segment("churned"))`,
			key:   keyAlice,
		},
		{name: "plain jsonlogic rule (baseline)", query: `{"==": [{"var": "targetingKey"}, "alice"]}`, key: keyAlice},
		{name: "jsonlogic member", query: jsonInclude, key: keyAlice},
	}

	for _, bench := range benches {
		b.Run(bench.name, func(b *testing.B) {
			svc := flagdef.NewService()
			flag := onOffFlag(queryRule("r", bench.query))
			require.NoError(b, flag.IsValid(svc))

			evalCtx := ffcontext.NewEvaluationContext(bench.key)
			flagCtx := flagdef.Context{Service: svc, Segments: provider}

			b.ReportAllocs()
			b.ResetTimer()

			for b.Loop() {
				flag.Value("f", evalCtx, flagCtx)
			}
		})
	}
}

// BenchmarkTypedAttributeSegment measures a segment lookup on an attribute that is read out of a typed object (a
// struct), by the depth of the attribute, the kind of its leaf and the width of the object.
func BenchmarkTypedAttributeSegment(b *testing.B) {
	rest := map[string]int{}
	for i := range 200 {
		rest["sibling"+strconv.Itoa(i)] = i
	}

	benches := []struct {
		attr   any
		name   string
		path   string
		wanted string
	}{
		{name: "depth 1 string", attr: typedLeaf[string]{ID: keyAlice}, path: "user.id", wanted: keyAlice},
		{name: "depth 1 number", attr: typedLeaf[int64]{ID: 12345}, path: "user.id", wanted: "12345"},
		{
			name: "depth 3 string", attr: typedNest[typedNest[typedLeaf[string]]]{
				Next: typedNest[typedLeaf[string]]{Next: typedLeaf[string]{ID: keyAlice}},
			}, path: "user.next.next.id", wanted: keyAlice,
		},
		{
			name: "depth 5 string", attr: typedNest[typedNest[typedNest[typedNest[typedLeaf[string]]]]]{
				Next: typedNest[typedNest[typedNest[typedLeaf[string]]]]{
					Next: typedNest[typedNest[typedLeaf[string]]]{
						Next: typedNest[typedLeaf[string]]{Next: typedLeaf[string]{ID: keyAlice}},
					},
				},
			}, path: "user.next.next.next.next.id", wanted: keyAlice,
		},
		{
			name:   "depth 2 in an object of 200 siblings",
			attr:   wideObject{Next: typedLeaf[string]{ID: keyAlice}, Rest: rest},
			path:   "user.next.id",
			wanted: keyAlice,
		},
	}

	for _, bench := range benches {
		b.Run(bench.name, func(b *testing.B) {
			provider := segment.NewMemoryProvider(map[string][]string{segIDs: {bench.wanted}})
			svc := flagdef.NewService()
			flag := onOffFlag(queryRule("r", bench.path+` in segment("ids")`))
			require.NoError(b, flag.IsValid(svc))

			evalCtx := ffcontext.NewEvaluationContextBuilder("k").AddCustom("user", bench.attr).Build()
			flagCtx := flagdef.Context{Service: svc, Segments: provider}

			b.ReportAllocs()
			b.ResetTimer()

			for b.Loop() {
				flag.Value("f", evalCtx, flagCtx)
			}
		})
	}
}

// BenchmarkStaticSegmentRule compares the rule over a static segment of 100 members, answered from the catalog of the
// evaluation, with the same segment asked of a memory provider (what a static segment cost before) and with a rule
// over an `in [...]` list of the same members.
func BenchmarkStaticSegmentRule(b *testing.B) {
	const members = 100

	list := make([]string, 0, members)
	quoted := make([]string, 0, members)

	for i := range members {
		id := "m" + strconv.Itoa(i)
		list = append(list, id)
		quoted = append(quoted, strconv.Quote(id))
	}

	catalog, err := segment.NewCatalogWithSets(
		map[string]*segment.MemberSet{segBeta: segment.NewMemberSet(list)},
		segment.Definition{Name: segBeta},
	)
	require.NoError(b, err)

	provider := segment.NewMemoryProvider(map[string][]string{segBeta: list})
	inList := `targetingKey in [` + strings.Join(quoted, ", ") + `]`

	benches := []struct {
		catalog  *segment.Catalog
		provider segment.Provider
		name     string
		query    string
		key      string
	}{
		{name: "in list, member", query: inList, key: keyM99},
		{name: "in list, not member", query: inList, key: keyZed},
		{name: "memory provider, member", query: nikunjyInclude, key: keyM99, provider: provider},
		{name: "memory provider, not member", query: nikunjyInclude, key: keyZed, provider: provider},
		{name: "static catalog, member", query: nikunjyInclude, key: keyM99, catalog: catalog},
		{name: "static catalog, not member", query: nikunjyInclude, key: keyZed, catalog: catalog},
	}

	for _, bench := range benches {
		b.Run(bench.name, func(b *testing.B) {
			svc := flagdef.NewService()
			flag := onOffFlag(queryRule("r", bench.query))
			require.NoError(b, flag.IsValid(svc))

			evalCtx := ffcontext.NewEvaluationContext(bench.key)
			flagCtx := flagdef.Context{Service: svc, Segments: bench.provider, SegmentCatalog: bench.catalog}

			b.ReportAllocs()
			b.ResetTimer()

			for b.Loop() {
				flag.Value("f", evalCtx, flagCtx)
			}
		})
	}
}

// largeInQuery returns `key in ["user-0000000", ...]` with 300000 ids, a ~4.5 MB query.
func largeInQuery() string {
	return largeInQueryVariant(300000, "")
}

// largeInQueryVariant is largeInQuery with a prefix in its ids, so that variants differ.
func largeInQueryVariant(n int, prefix string) string {
	var builder strings.Builder
	builder.Grow(n*16 + 16)
	_, _ = builder.WriteString(`key in [`)

	for i := range n {
		if i > 0 {
			_, _ = builder.WriteString(", ")
		}

		fmt.Fprintf(&builder, `"%suser-%07d"`, prefix, i)
	}

	_, _ = builder.WriteString(`]`)

	return builder.String()
}

// newValidatedFlag builds a flag with one targeting rule and validates it, as the flag
// cache does when it loads a configuration.
func newValidatedFlag(b *testing.B, svc *flagdef.Service, query string) *flagdef.InternalFlag {
	b.Helper()

	flg := &flagdef.InternalFlag{
		Variations: &map[string]*any{"on": new(any(true)), fixtures.VariationOff: new(any(false))},
		Rules: &[]flagdef.Rule{{
			Name:            new(targetingKey),
			Query:           new(query),
			VariationResult: new("on"),
		}},
		DefaultRule: &flagdef.Rule{VariationResult: new(fixtures.VariationOff)},
	}
	require.NoError(b, flg.IsValid(svc))

	return flg
}

// sharedBy100Flags returns 100 validated flags that carry the same 300000 ids list, each with
// its own copy of the text, as every flag parsed from a configuration file does.
func sharedBy100Flags(b *testing.B, svc *flagdef.Service) []*flagdef.InternalFlag {
	b.Helper()

	query := largeInQuery()

	flags := make([]*flagdef.InternalFlag, 100)
	for i := range flags {
		flags[i] = newValidatedFlag(b, svc, strings.Clone(query))
	}

	return flags
}

func benchValue(b *testing.B, svc *flagdef.Service, flags []*flagdef.InternalFlag, key string) {
	b.Helper()

	ctx := ffcontext.NewEvaluationContext(key)

	b.ReportAllocs()
	b.ResetTimer()

	for i := range b.N {
		flags[i%len(flags)].Value(fixtures.FlagKeyBare, ctx, flagdef.Context{Service: svc})
	}
}

// BenchmarkInternalFlagValue_LargeIn300kMiss evaluates a flag whose single rule lists 300000
// ids (a ~4.5 MB query) against a context that is not in the list.
func BenchmarkInternalFlagValue_LargeIn300kMiss(b *testing.B) {
	svc := flagdef.NewService()
	benchValue(b, svc, []*flagdef.InternalFlag{newValidatedFlag(b, svc, largeInQuery())}, someoneElse)
}

// BenchmarkInternalFlagValue_LargeIn300kHit is the same with the last id of the list.
func BenchmarkInternalFlagValue_LargeIn300kHit(b *testing.B) {
	svc := flagdef.NewService()
	benchValue(b, svc, []*flagdef.InternalFlag{newValidatedFlag(b, svc, largeInQuery())}, "user-0299999")
}

// BenchmarkInternalFlagValue_LargeIn300kSharedBy100Flags evaluates 100 flags that carry
// the same 300000 ids list, round-robin. Every flag owns its copy of the query text, as
// every flag parsed from a configuration file does.
func BenchmarkInternalFlagValue_LargeIn300kSharedBy100Flags(b *testing.B) {
	svc := flagdef.NewService()
	benchValue(b, svc, sharedBy100Flags(b, svc), someoneElse)
}

// BenchmarkInternalFlagValue_LargeIn300kDifferentIn10Flags evaluates 10 flags that carry 10
// different 300000 ids lists, round-robin (100 lists need too much memory).
func BenchmarkInternalFlagValue_LargeIn300kDifferentIn10Flags(b *testing.B) {
	svc := flagdef.NewService()

	flags := make([]*flagdef.InternalFlag, 10)
	for i := range flags {
		flags[i] = newValidatedFlag(b, svc, largeInQueryVariant(300000, fmt.Sprintf("list%d-", i)))
	}

	benchValue(b, svc, flags, someoneElse)
}

// BenchmarkInternalFlagValue_LargeIn300kParallel evaluates 100 flags sharing a 300000 ids
// list from all the CPUs.
func BenchmarkInternalFlagValue_LargeIn300kParallel(b *testing.B) {
	svc := flagdef.NewService()
	flags := sharedBy100Flags(b, svc)
	ctx := ffcontext.NewEvaluationContext(someoneElse)

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			flags[i%len(flags)].Value(fixtures.FlagKeyBare, ctx, flagdef.Context{Service: svc})
			i++
		}
	})
}

// benchReload is the time to load a configuration of 100 flags that carry the same list of ids
// while the previous configuration is still loaded.
func benchReload(b *testing.B, ids int) {
	b.Helper()

	svc := flagdef.NewService()
	query := largeInQueryVariant(ids, "")
	load := func() []*flagdef.InternalFlag {
		flags := make([]*flagdef.InternalFlag, 100)
		for i := range flags {
			flags[i] = newValidatedFlag(b, svc, strings.Clone(query))
		}

		return flags
	}
	previous := load()

	b.ReportAllocs()
	b.ResetTimer()

	for range b.N {
		// The loader builds the flags from the file before validating them.
		b.StopTimer()

		next := make([]*flagdef.InternalFlag, 100)
		for j := range next {
			next[j] = &flagdef.InternalFlag{
				Variations: &map[string]*any{"on": new(any(true)), fixtures.VariationOff: new(any(false))},
				Rules: &[]flagdef.Rule{{
					Name:            new(targetingKey),
					Query:           new(strings.Clone(query)),
					VariationResult: new("on"),
				}},
				DefaultRule: &flagdef.Rule{VariationResult: new(fixtures.VariationOff)},
			}
		}

		b.StartTimer()

		for _, f := range next {
			require.NoError(b, f.IsValid(svc))
		}

		runtime.KeepAlive(previous)

		previous = next
	}

	runtime.KeepAlive(previous)
}

func BenchmarkInternalFlagIsValid_Reload100FlagsSharingLargeIn(b *testing.B) { benchReload(b, 300000) }

func BenchmarkInternalFlagIsValid_Reload100FlagsSharing20kIn(b *testing.B) { benchReload(b, 20000) }

// BenchmarkInternalFlagValue_SmallQuery is the baseline that a query lookup change must
// not regress.
func BenchmarkInternalFlagValue_SmallQuery(b *testing.B) {
	svc := flagdef.NewService()
	flg := newValidatedFlag(b, svc, keyEqUserOneAnd)
	ctx := ffcontext.NewEvaluationContextBuilder(fixtures.UserKeyOne).
		AddCustom(fixtures.AttrPlan, fixtures.PlanPro).
		Build()

	b.ReportAllocs()
	b.ResetTimer()

	for range b.N {
		flg.Value(fixtures.FlagKeyBare, ctx, flagdef.Context{Service: svc})
	}
}

// BenchmarkInternalFlagValue_LargeIn300kGCEvery10 is BenchmarkInternalFlagValue_LargeIn300kMiss
// with two garbage collections, which drop the evaluators held by a [sync.Pool], every 10
// evaluations. The collections are not timed, what follows them is.
func BenchmarkInternalFlagValue_LargeIn300kGCEvery10(b *testing.B) {
	svc := flagdef.NewService()
	flg := newValidatedFlag(b, svc, largeInQuery())
	ctx := ffcontext.NewEvaluationContext(someoneElse)

	b.ReportAllocs()
	b.ResetTimer()

	for i := range b.N {
		if i%10 == 0 {
			b.StopTimer()
			//nolint:revive // forced double GC before benchmarking cold query compilation
			runtime.GC()
			//nolint:revive // second GC pass clears weak pointers and finalizers before timing
			runtime.GC()
			b.StartTimer()
		}

		flg.Value(fixtures.FlagKeyBare, ctx, flagdef.Context{Service: svc})
	}
}

func newSmallFlag(i int, query string) *flagdef.InternalFlag {
	flg := &flagdef.InternalFlag{
		Variations:  &map[string]*any{"on": new(any(true)), fixtures.VariationOff: new(any(false))},
		DefaultRule: &flagdef.Rule{VariationResult: new(fixtures.VariationOff)},
	}
	if query != "" {
		flg.Rules = &[]flagdef.Rule{{
			Name:            new(fmt.Sprintf("rule-%d", i)),
			Query:           new(query),
			VariationResult: new("on"),
		}}
	}

	return flg
}

func smallQueries(n int) []string {
	queries := make([]string, n)
	for i := range queries {
		queries[i] = fmt.Sprintf(`key eq "user-%d" and plan eq "pro"`, i)
	}

	return queries
}

// benchLoad measures the first load of count flags that each carry a distinct short query, the shape of a typical
// configuration file, into a Service that has compiled nothing. (It used one Service for every iteration, so only the
// first iteration compiled and the figure fell with the number of iterations: 22 ms became 4 ms for 1000 flags.)
func benchLoad(b *testing.B, count int) {
	b.Helper()

	benchColdLoad(b, count, count)
}

// benchColdLoad measures the first load of count flags into a Service that has compiled nothing: every query is
// compiled, as at the start of a relay or for a flag set of new queries. The flags carry one of texts distinct queries
// (texts == count is the typical file, texts below it flags that share their query), so that the rows with fewer texts
// show what compiling a text once per load is worth. The service and the flags are built outside the measure.
func benchColdLoad(b *testing.B, count, texts int) {
	b.Helper()

	queries := smallQueries(texts)

	var keep []*flagdef.InternalFlag

	b.ReportAllocs()

	for range b.N {
		b.StopTimer()

		svc := flagdef.NewService()
		flags := make([]*flagdef.InternalFlag, count)

		for j := range flags {
			flags[j] = newSmallFlag(j, strings.Clone(queries[j%texts]))
		}

		b.StartTimer()

		for _, flg := range flags {
			err := flg.IsValid(svc)
			if err != nil {
				require.NoError(b, err)
			}
		}

		keep = flags
	}

	_ = keep
}

func BenchmarkInternalFlagIsValid_ColdLoad(b *testing.B) {
	for _, count := range []int{1000, 10000} {
		for _, texts := range []int{count, 100, 10} {
			b.Run(fmt.Sprintf("flags=%d/texts=%d", count, texts), func(b *testing.B) { benchColdLoad(b, count, texts) })
		}
	}
}

func BenchmarkInternalFlagIsValid_Load1000SmallFlags(b *testing.B) { benchLoad(b, 1000) }

func BenchmarkInternalFlagIsValid_Load10000SmallFlags(b *testing.B) { benchLoad(b, 10000) }

// BenchmarkInternalFlagValue_Small10000DistinctFlags evaluates 10000 validated flags with
// distinct short queries, round-robin.
func BenchmarkInternalFlagValue_Small10000DistinctFlags(b *testing.B) {
	svc := flagdef.NewService()
	queries := smallQueries(10000)

	flags := make([]*flagdef.InternalFlag, len(queries))
	for i := range flags {
		flags[i] = newSmallFlag(i, queries[i])
		require.NoError(b, flags[i].IsValid(svc))
	}

	ctx := ffcontext.NewEvaluationContextBuilder(fixtures.UserKeyOne).
		AddCustom(fixtures.AttrPlan, fixtures.PlanPro).
		Build()

	b.ReportAllocs()
	b.ResetTimer()

	for i := range b.N {
		flags[i%len(flags)].Value(fixtures.FlagKeyBare, ctx, flagdef.Context{Service: svc})
	}
}

func BenchmarkInternalFlagValue_SmallQueryParallel(b *testing.B) {
	svc := flagdef.NewService()
	flg := newSmallFlag(0, keyEqUserOneAnd)
	require.NoError(b, flg.IsValid(svc))

	ctx := ffcontext.NewEvaluationContextBuilder(fixtures.UserKeyOne).
		AddCustom(fixtures.AttrPlan, fixtures.PlanPro).
		Build()

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			flg.Value(fixtures.FlagKeyBare, ctx, flagdef.Context{Service: svc})
		}
	})
}

func BenchmarkInternalFlagValue_NoQuery(b *testing.B) {
	svc := flagdef.NewService()
	flg := newSmallFlag(0, "")
	require.NoError(b, flg.IsValid(svc))

	ctx := ffcontext.NewEvaluationContext(fixtures.UserKeyOne)

	b.ReportAllocs()
	b.ResetTimer()

	for range b.N {
		flg.Value(fixtures.FlagKeyBare, ctx, flagdef.Context{Service: svc})
	}
}

// BenchmarkInternalFlagValue_ScheduledNotDue evaluates a flag whose scheduled steps are all in the future.
func BenchmarkInternalFlagValue_ScheduledNotDue(b *testing.B) {
	svc := flagdef.NewService()
	flg := newSmallFlag(0, "")
	flg.Scheduled = &[]flagdef.ScheduledStep{{
		Date:        flagspec.UTCPtr(time.Date(2099, 1, 1, 0, 0, 0, 0, time.UTC)),
		DefaultRule: &flagdef.Rule{VariationResult: new("on")},
	}}
	require.NoError(b, flg.IsValid(svc))

	ctx := ffcontext.NewEvaluationContext(fixtures.UserKeyOne)

	b.ReportAllocs()
	b.ResetTimer()

	for range b.N {
		flg.Value(fixtures.FlagKeyBare, ctx, flagdef.Context{Service: svc})
	}
}

func BenchmarkInternalFlagValue_JSONLogic(b *testing.B) {
	svc := flagdef.NewService()
	flg := newSmallFlag(0, `{"and": [{"==": [{"var": "key"}, "user-1"]}, {"==": [{"var": "plan"}, "pro"]}]}`)
	require.NoError(b, flg.IsValid(svc))

	ctx := ffcontext.NewEvaluationContextBuilder(fixtures.UserKeyOne).
		AddCustom(fixtures.AttrPlan, fixtures.PlanPro).
		Build()

	b.ReportAllocs()
	b.ResetTimer()

	for range b.N {
		flg.Value(fixtures.FlagKeyBare, ctx, flagdef.Context{Service: svc})
	}
}

// BenchmarkRuleEvaluate_NotValidated evaluates a rule that was never validated, as a rule built
// in code is.
func BenchmarkRuleEvaluate_NotValidated(b *testing.B) {
	svc := flagdef.NewService()
	r := flagdef.Rule{
		Query:           new(keyEqUserOneAnd),
		VariationResult: new("on"),
	}
	ctx := ffcontext.NewEvaluationContextBuilder(fixtures.UserKeyOne).
		AddCustom(fixtures.AttrPlan, fixtures.PlanPro).
		Build()

	b.ReportAllocs()
	b.ResetTimer()

	for range b.N {
		//nolint:errcheck // benchmark measures steady-state call
		_, _ = r.Evaluate(svc, fixtures.UserKeyOne, ctx, fixtures.FlagKeyBare, false)
	}
}

// BenchmarkInternalFlagValue_Scheduled evaluates a flag with a scheduled rollout, which copies the
// flag through JSON on every evaluation.
func BenchmarkInternalFlagValue_Scheduled(b *testing.B) {
	svc := flagdef.NewService()
	flg := newSmallFlag(0, keyEqUserOneAnd)
	past := clocktest.Instant().Add(-time.Hour)
	flg.Scheduled = &[]flagdef.ScheduledStep{{
		Rules: &[]flagdef.Rule{{
			Name:  new("rule-0"),
			Query: new(keyEqUserOneAnd),
		}},
		Date: flagspec.UTCPtr(past),
	}}
	require.NoError(b, flg.IsValid(svc))

	ctx := ffcontext.NewEvaluationContextBuilder(fixtures.UserKeyOne).
		AddCustom(fixtures.AttrPlan, fixtures.PlanPro).
		Build()

	b.ReportAllocs()
	b.ResetTimer()

	for range b.N {
		flg.Value(fixtures.FlagKeyBare, ctx, flagdef.Context{Service: svc})
	}
}

func heapInUse() float64 {
	//nolint:revive // forced double GC before reading live heap MemStats in benchmark
	runtime.GC()
	//nolint:revive // second GC pass clears weak pointers and finalizers before MemStats
	runtime.GC()

	var m runtime.MemStats
	runtime.ReadMemStats(&m)

	return float64(m.HeapAlloc)
}

// BenchmarkHeap_AfterLoadAndReloads reports the heap retained by a loaded configuration of 1000
// flags with distinct short queries, each evaluated once (heap-load-B), and after 30 reloads that
// change every query (heap-reloads-B).
func BenchmarkHeap_AfterLoadAndReloads(b *testing.B) {
	svc := flagdef.NewService()
	ctx := ffcontext.NewEvaluationContextBuilder(fixtures.UserKeyOne).
		AddCustom(fixtures.AttrPlan, fixtures.PlanPro).
		Build()

	for range b.N {
		base := heapInUse()
		load := func(generation int) []*flagdef.InternalFlag {
			flags := make([]*flagdef.InternalFlag, 1000)
			for j := range flags {
				flags[j] = newSmallFlag(j, fmt.Sprintf(`key eq "user-%d-%d" and plan eq "pro"`, generation, j))
				require.NoError(b, flags[j].IsValid(svc))
				flags[j].Value(fixtures.FlagKeyBare, ctx, flagdef.Context{Service: svc})
			}

			return flags
		}
		current := load(0)
		afterLoad := heapInUse() - base

		for g := 1; g <= 30; g++ {
			current = load(g)
		}

		afterReloads := heapInUse() - base

		b.ReportMetric(afterLoad, "heap-load-B")
		b.ReportMetric(afterReloads, "heap-reloads-B")
		runtime.KeepAlive(current)
	}
}

// BenchmarkHeap_LargeListReloads reports the heap retained after 8 reloads of 5 flags that carry
// a 20000 ids list, each reload with another list, every flag evaluated once (heap-B).
func BenchmarkHeap_LargeListReloads(b *testing.B) {
	svc := flagdef.NewService()
	ctx := ffcontext.NewEvaluationContext(someoneElse)

	for range b.N {
		base := heapInUse()

		var current []*flagdef.InternalFlag

		for g := range 8 {
			query := largeInQueryVariant(20000, fmt.Sprintf("gen%d-", g))

			current = make([]*flagdef.InternalFlag, 5)
			for j := range current {
				current[j] = newValidatedFlag(b, svc, strings.Clone(query))
				current[j].Value(fixtures.FlagKeyBare, ctx, flagdef.Context{Service: svc})
			}
		}

		b.ReportMetric(heapInUse()-base, "heap-B")
		runtime.KeepAlive(current)
	}
}

// BenchmarkInternalFlagValue_DisabledWithMetadata measures the disabled path of a flag that has a metadata block:
// the metadata that is returned is a copy the caller owns, so this path allocates it.
func BenchmarkInternalFlagValue_DisabledWithMetadata(b *testing.B) {
	flg := &flagdef.InternalFlag{
		Variations:  &map[string]*any{"on": new(any("on"))},
		DefaultRule: &flagdef.Rule{VariationResult: new("on")},
		Disable:     new(true),
		Metadata:    &map[string]any{ownerKey: "team-a", "description": "a flag"},
	}
	flagContext := flagdef.Context{Service: flagdef.NewService()}
	evalCtx := ffcontext.NewEvaluationContext("user")

	b.ReportAllocs()

	for b.Loop() {
		_, _ = flg.Value("flag", evalCtx, flagContext)
	}
}
