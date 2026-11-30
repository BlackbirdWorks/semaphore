package flagdef_test

import (
	"encoding/json"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

const (
	nobody      = "nobody"
	user0000001 = "user-0000001"
	userRepl    = "user-replaced"
	idPrefix    = "user-"
)

// idList returns `key in ["user-0000000", ...]` with count ids, where the id at position replaced (if it is not
// negative) is changed to replacement. A query of 200 ids is long enough to be given a key by validation.
func idList(count, replaced int, replacement string) string {
	var builder strings.Builder

	builder.Grow(count*16 + 16)
	builder.WriteString(`key in [`)

	for i := range count {
		if i > 0 {
			builder.WriteString(", ")
		}

		if i == replaced {
			fmt.Fprintf(&builder, `"%s"`, replacement)

			continue
		}

		fmt.Fprintf(&builder, `"user-%07d"`, i)
	}

	builder.WriteString(`]`)

	return builder.String()
}

// applies reports whether the rule applies to the evaluation context of key.
func applies(svc *flagdef.Service, r *flagdef.Rule, key string) bool {
	_, err := r.Evaluate(svc, key, ffcontext.NewEvaluationContext(key), "test-flag", false)

	return err == nil
}

func validatedFlag(tb testing.TB, svc *flagdef.Service, queries ...string) *flagdef.InternalFlag {
	tb.Helper()

	f := newFlagWithQueries(queries...)
	require.NoError(tb, f.IsValid(svc))

	return f
}

// A validated rule is evaluated through the key that validation saved in it. The rule that was changed, copied or
// given a key by hand is always evaluated with the evaluator of the query it has.
func TestRule_Evaluate_ValidatedQueryThatWasChanged(t *testing.T) {
	t.Parallel()

	listA, listB := idList(200, -1, ""), idList(200, 1, userRepl)

	tests := []struct {
		// mutate changes a validated rule, or returns another rule to evaluate.
		mutate func(r *flagdef.Rule) *flagdef.Rule
		name   string
		// wantMatches and wantNoMatch are keys that must (not) apply to the rule afterwards.
		wantMatches, wantNoMatch string
	}{
		{
			name:        "unchanged rule",
			mutate:      func(r *flagdef.Rule) *flagdef.Rule { return r },
			wantMatches: user0000001, wantNoMatch: userRepl,
		},
		{
			name: "copy of the rule keeps the hash",
			mutate: func(r *flagdef.Rule) *flagdef.Rule {
				c := *r

				return &c
			},
			wantMatches: user0000001, wantNoMatch: userRepl,
		},
		{
			name: "query rewritten through its pointer is never evaluated with the old evaluator",
			mutate: func(r *flagdef.Rule) *flagdef.Rule {
				*r.Query = listB

				return r
			},
			wantMatches: userRepl, wantNoMatch: user0000001,
		},
		{
			name: "another query with the hash of the old one",
			mutate: func(r *flagdef.Rule) *flagdef.Rule {
				q := listB
				c := *r
				c.Query = &q

				return &c
			},
			wantMatches: userRepl, wantNoMatch: user0000001,
		},
		{
			name: "same text in another string keeps the evaluator",
			mutate: func(r *flagdef.Rule) *flagdef.Rule {
				c := *r
				q := strings.Clone(*r.Query)
				c.Query = &q

				return &c
			},
			wantMatches: user0000001, wantNoMatch: userRepl,
		},
		{
			name: "merging a query resets the hash",
			mutate: func(r *flagdef.Rule) *flagdef.Rule {
				q := listB
				r.MergeRules(flagdef.Rule{Query: &q})

				return r
			},
			wantMatches: userRepl, wantNoMatch: user0000001,
		},
		{
			name: "hash that is not the one of any query",
			mutate: func(r *flagdef.Rule) *flagdef.Rule {
				c := *r
				c.QueryHash = 12345

				return &c
			},
			wantMatches: user0000001, wantNoMatch: userRepl,
		},
		{
			name: "rule that was not validated",
			mutate: func(*flagdef.Rule) *flagdef.Rule {
				return &flagdef.Rule{Query: new(listA), VariationResult: new("on")}
			},
			wantMatches: user0000001, wantNoMatch: userRepl,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc := flagdef.NewService()
			flg := validatedFlag(t, svc, listA)
			require.NotZero(t, (*flg.Rules)[0].QueryHash)

			r := tt.mutate(&(*flg.Rules)[0])

			assert.True(t, applies(svc, r, tt.wantMatches))
			assert.False(t, applies(svc, r, tt.wantNoMatch))
			runtime.KeepAlive(flg)
		})
	}
}

// A rule is given a key by validation when its query is a nikunjy query of at least 1024 bytes; the key is never
// serialized and never makes two flags differ.
func TestRule_QueryHash(t *testing.T) {
	t.Parallel()

	long := idList(200, -1, "")
	justUnder := `key eq "` + strings.Repeat("a", 1024-len(`key eq ""`)-1) + `"`
	exactly := `key eq "` + strings.Repeat("a", 1024-len(`key eq ""`)) + `"`

	tests := []struct {
		name  string
		query string
		// wantHash is whether validation saves a key in the rule
		wantHash bool
	}{
		{name: "short query", query: `key eq "a"`},
		{name: "query just under the length", query: justUnder},
		{name: "query of the length", query: exactly, wantHash: true},
		{name: "long query", query: long, wantHash: true},
		{name: "long jsonlogic query", query: `{"in": [{"var": "key"}, ` + long[len("key in "):] + `]}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc := flagdef.NewService()
			flg := validatedFlag(t, svc, tt.query)
			again := validatedFlag(t, svc, strings.Clone(tt.query))
			rule := &(*flg.Rules)[0]

			assert.Equal(t, tt.wantHash, rule.QueryHash != 0)
			assert.Equal(t, rule.QueryHash, (*again.Rules)[0].QueryHash, "two loads of one text have one key")

			asJSON, err := json.Marshal(flg)
			require.NoError(t, err)
			assert.NotContains(t, strings.ToLower(string(asJSON)), "hash")

			var decoded flagdef.InternalFlag
			require.NoError(
				t,
				json.Unmarshal(
					[]byte(`{"targeting":[{"query":"key eq \"a\"","variation":"on","queryHash":7}]}`),
					&decoded,
				),
			)
			assert.Zero(t, (*decoded.Rules)[0].QueryHash, "a key is never read from a configuration")

			assert.True(t, cmp.Equal(flg, again), "two loads of the same flag are the same flag")
			assert.False(t, cmp.Equal(flg, validatedFlag(t, svc, tt.query+" ")))
			runtime.KeepAlive(flg)
			runtime.KeepAlive(again)
		})
	}
}

func TestInternalFlag_IsValid_InvalidQueryHasNoKey(t *testing.T) {
	t.Parallel()

	svc := flagdef.NewService()
	flg := newFlagWithQueries(idList(200, -1, "") + ` and`)

	require.Error(t, flg.IsValid(svc))
	assert.Zero(t, (*flg.Rules)[0].QueryHash, "an invalid flag must not index its queries")
}

// Two long lists that differ by one id, in several flags and different rule positions, are evaluated with their own
// query by concurrent evaluations.
func TestRule_Evaluate_NearIdenticalLongQueries(t *testing.T) {
	t.Parallel()

	tests := []struct {
		listB     func(n int) string
		name      string
		wantOnlyA string // only in A
		wantOnlyB string // only in B
		n         int
	}{
		{
			name: "20k ids, one id differs, same length", n: 20000,
			listB:     func(n int) string { return idList(n, n/2, "usex-0010000") },
			wantOnlyA: "user-0010000", wantOnlyB: "usex-0010000",
		},
		{
			name: "20k ids, the last id differs, same length", n: 20000,
			listB:     func(n int) string { return idList(n, n-1, "usex-0019999") },
			wantOnlyA: "user-0019999", wantOnlyB: "usex-0019999",
		},
		{
			name: "ids, one id is longer, different length", n: 20000,
			listB:     func(n int) string { return idList(n, n/2, "user-0010000-longer") },
			wantOnlyA: "user-0010000", wantOnlyB: "user-0010000-longer",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc := flagdef.NewService()
			listA, listB := idList(tt.n, -1, ""), tt.listB(tt.n)
			require.NotEqual(t, listA, listB)

			flags := []*flagdef.InternalFlag{
				validatedFlag(t, svc, strings.Clone(listA), strings.Clone(listB)),
				validatedFlag(t, svc, strings.Clone(listB), strings.Clone(listA)),
				validatedFlag(t, svc, strings.Clone(listA)),
			}

			var rulesA, rulesB []*flagdef.Rule

			for _, f := range flags {
				for i := range *f.Rules {
					r := &(*f.Rules)[i]
					if r.GetQuery() == listA {
						rulesA = append(rulesA, r)
					} else {
						rulesB = append(rulesB, r)
					}
				}
			}

			require.Len(t, rulesA, 3)
			require.Len(t, rulesB, 2)

			var wg sync.WaitGroup

			for range 8 {
				wg.Go(func() {
					for range 3 {
						for _, r := range rulesA {
							assert.True(t, applies(svc, r, tt.wantOnlyA), "the id of list A must match list A")
							assert.False(t, applies(svc, r, tt.wantOnlyB), "the id of list B must not match list A")
							assert.True(t, applies(svc, r, user0000001))
							assert.False(t, applies(svc, r, nobody))
						}

						for _, r := range rulesB {
							assert.True(t, applies(svc, r, tt.wantOnlyB), "the id of list B must match list B")
							assert.False(t, applies(svc, r, tt.wantOnlyA), "the id of list A must not match list B")
							assert.True(t, applies(svc, r, user0000001))
							assert.False(t, applies(svc, r, nobody))
						}
					}
				})
			}

			wg.Wait()
			runtime.KeepAlive(flags)
		})
	}
}

// Every reload changes some queries or keeps them: each flag is evaluated with the query of its own load.
func TestInternalFlag_IsValid_Reloads(t *testing.T) {
	t.Parallel()

	svc := flagdef.NewService()

	const flags = 10

	// listOf is a list of 200 ids where the first one is the id of the generation and the flag
	idOf := func(gen, f int) string { return fmt.Sprintf("gen-%d-%d", gen, f%3) }
	load := func(gen int) []*flagdef.InternalFlag {
		set := make([]*flagdef.InternalFlag, flags)
		for f := range set {
			set[f] = validatedFlag(t, svc, idList(200, 0, idOf(gen, f)))
		}

		return set
	}

	check := func(set []*flagdef.InternalFlag, gen int) {
		for f, flg := range set {
			r := &(*flg.Rules)[0]
			assert.True(t, applies(svc, r, idOf(gen, f)))
			assert.False(t, applies(svc, r, idOf(gen-1, f)), "stale evaluator of the previous load")
		}
	}

	current := load(0)
	check(current, 0)

	for gen := 1; gen <= 30; gen++ {
		// Even generations reload the same queries, the others change them.
		queriesOf := gen
		if gen%2 == 0 {
			queriesOf = gen - 1
		}

		next := load(queriesOf)
		check(next, queriesOf)
		runtime.KeepAlive(current)

		current = next

		runtime.GC()
	}

	runtime.KeepAlive(current)
}

// Evaluations that run while the flags are reloaded and collected always read the list of their own flag.
func TestInternalFlag_Value_DuringReloads(t *testing.T) {
	t.Parallel()

	svc := flagdef.NewService()
	listA, listB := idList(2000, -1, ""), idList(2000, 1000, "usex-0001000")

	var current struct {
		flags []*flagdef.InternalFlag
		mu    sync.RWMutex
	}

	newSet := func(i int) []*flagdef.InternalFlag {
		a, b := listA, listB
		if i%2 == 1 {
			a, b = listB, listA
		}

		return []*flagdef.InternalFlag{validatedFlag(t, svc, strings.Clone(a)), validatedFlag(t, svc, strings.Clone(b))}
	}
	current.flags = newSet(0)

	stop := make(chan struct{})

	var wg sync.WaitGroup

	for range 6 {
		wg.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}

				current.mu.RLock()
				set := current.flags
				current.mu.RUnlock()
				// Whatever the set, one flag has list A and the other list B.
				for _, f := range set {
					r := &(*f.Rules)[0]
					isA := strings.Contains(r.GetQuery(), "user-0001000")
					assert.Equal(t, isA, applies(svc, r, "user-0001000"))
					assert.Equal(t, !isA, applies(svc, r, "usex-0001000"))
				}
			}
		})
	}

	for i := 1; i <= 20; i++ {
		next := newSet(i)

		current.mu.Lock()
		current.flags = next
		current.mu.Unlock()
		runtime.GC()
	}

	close(stop)
	wg.Wait()
}

// BenchmarkRule_ValidateThenEvaluate measures loading a rule with a query never seen before: validating it, as the
// flag cache does on every configuration load, then evaluating it once.
func BenchmarkRule_ValidateThenEvaluate(b *testing.B) {
	variations := map[string]*any{"on": new(any(true))}
	ctx := ffcontext.NewEvaluationContext(fixtures.UserKeyOne)
	svc := flagdef.NewService()

	b.ReportAllocs()
	b.ResetTimer()

	for i := range b.N {
		if i%1000 == 0 {
			b.StopTimer()

			svc = flagdef.NewService()

			b.StartTimer()
		}

		r := flagdef.Rule{
			VariationResult: new("on"),
			Query:           new(fmt.Sprintf(`key eq "user-%d"`, i)),
		}
		require.NoError(b, r.IsValid(svc, false, variations))
		_, _ = r.Evaluate(svc, fixtures.UserKeyOne, ctx, "test-flag", false)
	}
}
