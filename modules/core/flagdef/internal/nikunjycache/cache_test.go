package nikunjycache_test

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/evalcore"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef/internal/nikunjycache"
	"github.com/blackbirdworks/semaphore/rules/parser"
)

const (
	keyEqA      = `key eq "a"`
	keyEqB      = `key eq "b"`
	jsonQuery   = `{"==": [{"var": "key"}, "a"]}`
	waitTimeout = 10 * time.Second
	waitTick    = 10 * time.Millisecond
)

var errProbe = errors.New("probe: the query is not cached")

type testRule struct {
	query    *string
	hash     uint64
	disabled bool
}

func access() nikunjycache.Access[testRule] {
	return nikunjycache.Access[testRule]{
		Enabled:   func(r *testRule) bool { return !r.disabled },
		Query:     func(r *testRule) *string { return r.query },
		Hash:      func(r *testRule) *uint64 { return &r.hash },
		IsNikunjy: func(raw string) bool { return !strings.HasPrefix(strings.TrimSpace(raw), "{") },
	}
}

// counter wraps the parser: it counts the parses, and in the probe mode it refuses to parse, so that asking for a
// query tells whether it is cached without caching it.
type counter struct {
	parses  atomic.Int64
	probing atomic.Bool
}

func (c *counter) parse(query string) (*parser.Evaluator, error) {
	if c.probing.Load() {
		return nil, errProbe
	}

	c.parses.Add(1)

	got, err := parser.NewEvaluator(query)
	if err != nil {
		return got, fmt.Errorf("new evaluator: %w", err)
	}

	return got, nil
}

// cached is whether the query has an evaluator in the cache.
func (c *counter) cached(cache *nikunjycache.Cache, query string) bool {
	c.probing.Store(true)
	defer c.probing.Store(false)

	_, err := cache.Get(query)

	return !errors.Is(err, errProbe)
}

func newCache(count *counter, opts ...nikunjycache.Option) *nikunjycache.Cache {
	return nikunjycache.New(append([]nikunjycache.Option{
		nikunjycache.WithParser(count.parse),
		nikunjycache.WithKeysMinQueryLen(0),
	}, opts...)...)
}

// load validates the queries as the rules of a flag are: the cache is given the rules, validates the queries that
// it does not know, and indexes them.
func load(tb testing.TB, cache *nikunjycache.Cache, queries ...string) *[]testRule {
	tb.Helper()

	rules := make([]testRule, len(queries))
	for i := range queries {
		rules[i].query = &queries[i]
	}

	known := nikunjycache.Known(cache, access(), &rules)
	retained := nikunjycache.Retain(cache, access(), &rules, known)
	evaluators := make([]*parser.Evaluator, len(rules))

	for i := range rules {
		if len(known) > i && known[i].Evaluator != nil {
			evaluators[i] = known[i].Evaluator

			continue
		}

		if !access().IsNikunjy(*rules[i].query) {
			continue
		}

		evaluator, err := cache.Validate(evalcore.StrTrim(*rules[i].query))
		require.NoError(tb, err)

		evaluators[i] = evaluator
	}

	nikunjycache.Index(cache, access(), &rules, retained, evaluators)

	return &rules
}

// lookup is the evaluator that the key of the rule leads to.
func lookup(cache *nikunjycache.Cache, rules *[]testRule, i int) *parser.Evaluator {
	return cache.Lookup((*rules)[i].hash, *(*rules)[i].query)
}

// applies is whether the evaluator accepts the key.
func applies(tb testing.TB, evaluator *parser.Evaluator, key string) bool {
	tb.Helper()

	ok, err := evaluator.Process(map[string]any{"key": key})
	assert.NoError(tb, err)

	return ok
}

func eventually(t *testing.T, condition func() bool, msg string) {
	t.Helper()
	require.Eventually(t, func() bool {
		runtime.GC()

		return condition()
	}, waitTimeout, waitTick, msg)
}

// idList returns `key in ["user-0000000", ...]` with count ids, where the id at position replaced (if it is not
// negative) is changed to replacement.
func idList(count, replaced int, replacement string) string {
	var builder strings.Builder

	_, _ = builder.WriteString(`key in [`)

	for i := range count {
		if i > 0 {
			_, _ = builder.WriteString(", ")
		}

		if i == replaced {
			fmt.Fprintf(&builder, `"%s"`, replacement)

			continue
		}

		fmt.Fprintf(&builder, `"user-%07d"`, i)
	}

	_, _ = builder.WriteString(`]`)

	return builder.String()
}

func TestCache_Get(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		query string
		// wantErr is whether the query does not parse, wantParses the number of parses after asking twice
		wantErr    bool
		wantParses int64
	}{
		{name: "a query is parsed once", query: keyEqA, wantParses: 1},
		{
			name:       "a query that does not parse is parsed every time",
			query:      `invalid query syntax`,
			wantErr:    true,
			wantParses: 2,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var count counter

			cache := newCache(&count)
			first, firstErr := cache.Get(tt.query)
			second, secondErr := cache.Get(tt.query)

			assert.Equal(t, tt.wantErr, firstErr != nil)
			assert.Equal(t, tt.wantErr, secondErr != nil)
			assert.Same(t, first, second)
			assert.Equal(t, tt.wantParses, count.parses.Load())
		})
	}
}

func TestCache_GetConcurrently(t *testing.T) {
	t.Parallel()

	var count counter

	cache := newCache(&count)

	const query = `group eq "match"`

	expected, err := cache.Get(query)
	require.NoError(t, err)

	var (
		wg     sync.WaitGroup
		errsMu sync.Mutex
		errs   []error
	)

	// require runs on the test goroutine only, so the errors are collected and checked after the wait
	collect := func(err error) {
		errsMu.Lock()
		defer errsMu.Unlock()

		errs = append(errs, err)
	}

	for goroutine := range 4 * runtime.GOMAXPROCS(0) {
		wg.Go(func() {
			for i := range 200 {
				shared, getErr := cache.Get(query)
				if getErr != nil {
					collect(getErr)

					return
				}

				assert.Same(t, expected, shared, "every evaluation must share the cached evaluator")

				wantMatch := (goroutine+i)%2 == 0
				group := "other"

				if wantMatch {
					group = "match"
				}

				ok, processErr := shared.Process(map[string]any{"group": group})
				collect(processErr)
				assert.Equal(t, wantMatch, ok, "goroutine %d iteration %d", goroutine, i)
			}
		})
	}

	wg.Wait()
	require.NoError(t, errors.Join(errs...))
	assert.Equal(t, int64(1), count.parses.Load())
}

func TestCache_Validate(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		query string
		// wantErr is whether every validation fails, wantCached whether the query stays cached
		wantErr, wantCached bool
	}{
		{name: "a valid query is cached for evaluation", query: keyEqA, wantCached: true},
		{name: "a query that does not parse fails every validation", query: `invalid query syntax`, wantErr: true},
		{
			name:  "a query that parses but fails on an empty context fails every validation",
			query: `key co 1`, wantErr: true, wantCached: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var count counter

			cache := newCache(&count)

			first, firstErr := cache.Validate(tt.query)

			runtime.GC()
			runtime.GC()

			second, secondErr := cache.Validate(tt.query)

			assert.Equal(t, tt.wantErr, firstErr != nil)
			assert.Equal(t, tt.wantErr, secondErr != nil, "validating a query again must give the same result")
			assert.Equal(t, tt.wantCached, count.cached(cache, tt.query))

			if !tt.wantErr {
				assert.Same(t, first, second)
				assert.Equal(t, int64(1), count.parses.Load())
			}
		})
	}
}

// cachedAs reports whether every query of queries is cached as want says (not cached when want has no entry).
func cachedAs(count *counter, cache *nikunjycache.Cache, queries, want map[string]bool) bool {
	for query := range queries {
		if count.cached(cache, query) != want[query] {
			return false
		}
	}

	return true
}

// A reload evicts the queries that no rule list uses any more, and keeps the ones another list still uses.
func TestRetain_ReleasesWithItsRules(t *testing.T) {
	t.Parallel()

	const (
		removed = `key eq "removed-by-reload"`
		kept    = `key eq "kept-by-reload"`
		added   = `key eq "added-by-reload"`
	)

	tests := []struct {
		wantCached      map[string]bool
		wantCachedAtEnd map[string]bool
		name            string
		oldQueries      []string
		newQueries      []string
	}{
		{
			name:       "a reload evicts the removed query and keeps the others",
			oldQueries: []string{removed, kept, jsonQuery}, newQueries: []string{kept, added},
			wantCached:      map[string]bool{removed: false, kept: true, added: true},
			wantCachedAtEnd: map[string]bool{removed: false, kept: false, added: false},
		},
		{
			name:       "a query that two lists share stays until both are collected",
			oldQueries: []string{kept}, newQueries: []string{kept},
			wantCached:      map[string]bool{kept: true},
			wantCachedAtEnd: map[string]bool{kept: false},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var count counter

			cache := newCache(&count, nikunjycache.WithKeys(false))
			oldRules := load(t, cache, tt.oldQueries...)
			newRules := load(t, cache, tt.newQueries...)

			assert.True(t, count.cached(cache, tt.newQueries[0]), "both lists are validated")
			runtime.KeepAlive(oldRules)

			oldRules = nil

			eventually(t, func() bool { return cachedAs(&count, cache, tt.wantCached, tt.wantCached) },
				"the old rules must release their queries once collected")

			runtime.KeepAlive(newRules)

			newRules = nil

			eventually(t, func() bool { return cachedAs(&count, cache, tt.wantCached, tt.wantCachedAtEnd) },
				"the last rules that use a query must evict it once collected")

			runtime.KeepAlive(oldRules)
			runtime.KeepAlive(newRules)
		})
	}
}

// Every rule that is indexed is found by its key; the rules with one text share the evaluator and the bytes of the
// text.
func TestIndex_Lookup(t *testing.T) {
	t.Parallel()

	const query = `key eq "shared"`

	tests := []struct {
		// queryOf returns the query of rule r of list l.
		queryOf func(l, r int) string
		name    string
		lists   int
		rules   int
		// wantEvaluators is the number of distinct evaluators behind all the rules.
		wantEvaluators int
	}{
		{
			name: "the same text in many rules of many lists shares one evaluator", lists: 20, rules: 5,
			queryOf: func(_, _ int) string { return strings.Clone(query) }, wantEvaluators: 1,
		},
		{
			name: "different texts have different evaluators", lists: 4, rules: 3,
			queryOf:        func(l, r int) string { return fmt.Sprintf(`key eq "shared-%d-%d"`, l, r) },
			wantEvaluators: 12,
		},
		{
			name: "texts that differ by whitespace or case are different queries", lists: 1, rules: 4,
			queryOf: func(_, r int) string {
				return []string{`key eq "shared"`, `key  eq "shared"`, `KEY eq "shared"`, `key eq "shared" `}[r]
			},
			wantEvaluators: 4,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var count counter

			cache := newCache(&count)
			lists := make([]*[]testRule, tt.lists)

			for list := range lists {
				queries := make([]string, tt.rules)
				for r := range queries {
					queries[r] = tt.queryOf(list, r)
				}

				lists[list] = load(t, cache, queries...)
			}

			distinct := map[*parser.Evaluator]string{}
			bytesOf := map[string]*byte{}

			for _, rules := range lists {
				for i := range *rules {
					text := *(*rules)[i].query
					evaluator := lookup(cache, rules, i)
					require.NotNil(t, evaluator, "an indexed rule must be found by its key")

					distinct[evaluator] = text

					if shared, ok := bytesOf[text]; ok {
						assert.Same(t, shared, unsafe.StringData(text), "rules with one text share its bytes")
					}

					bytesOf[text] = unsafe.StringData(text)

					want, err := cache.Get(evalcore.StrTrim(text))
					require.NoError(t, err)
					assert.Same(t, want, evaluator, "the key must lead to the evaluator of the query text")
				}
			}

			assert.Len(t, distinct, tt.wantEvaluators)
			runtime.KeepAlive(lists)
		})
	}
}

// Two large lists that differ by one id never share an evaluator, even when they are validated in several lists, in
// different positions, and evaluated at the same time.
func TestIndex_NearIdenticalLargeQueries(t *testing.T) {
	t.Parallel()

	tests := []struct {
		listB     func(n int) string
		name      string
		wantOnlyA string // only in A
		wantOnlyB string // only in B
		n         int
	}{
		{
			name: "300k ids, one id differs, same length", n: 300000,
			listB:     func(n int) string { return idList(n, n/2, "usex-0150000") },
			wantOnlyA: "user-0150000", wantOnlyB: "usex-0150000",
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

			var count counter

			cache := newCache(&count)
			listA, listB := idList(tt.n, -1, ""), tt.listB(tt.n)
			require.NotEqual(t, listA, listB)

			lists := []*[]testRule{
				load(t, cache, strings.Clone(listA), strings.Clone(listB)),
				load(t, cache, strings.Clone(listB), strings.Clone(listA)),
				load(t, cache, strings.Clone(listA)),
			}
			evalA, evalB := lookup(cache, lists[0], 0), lookup(cache, lists[0], 1)
			require.NotNil(t, evalA)
			require.NotNil(t, evalB)
			assert.NotSame(t, evalA, evalB, "two different queries must never share an evaluator")
			assert.Same(t, evalB, lookup(cache, lists[1], 0))
			assert.Same(t, evalA, lookup(cache, lists[1], 1))
			assert.Same(t, evalA, lookup(cache, lists[2], 0))

			var wg sync.WaitGroup

			for range 8 {
				wg.Go(func() {
					for range 3 {
						assert.True(t, applies(t, evalA, tt.wantOnlyA))
						assert.False(t, applies(t, evalA, tt.wantOnlyB))
						assert.True(t, applies(t, evalB, tt.wantOnlyB))
						assert.False(t, applies(t, evalB, tt.wantOnlyA))
					}
				})
			}

			wg.Wait()
			runtime.KeepAlive(lists)
		})
	}
}

// Lookup leads to the evaluator of a text only for that text.
func TestCache_Lookup(t *testing.T) {
	t.Parallel()

	tests := []struct {
		// key and raw are what Lookup is asked, from the key of a rule that was indexed with the text keyEqA
		key func(indexed uint64) uint64
		raw func(indexed string) string
		// name describes the call, wantFound whether it leads to the evaluator of keyEqA
		name      string
		wantFound bool
	}{
		{
			name: "the key and the text of the rule", wantFound: true,
			key: func(k uint64) uint64 { return k }, raw: func(r string) string { return r },
		},
		{
			name: "the same text in another string", wantFound: true,
			key: func(k uint64) uint64 { return k }, raw: strings.Clone,
		},
		{
			name: "the key of another text with the text of the rule",
			key:  func(k uint64) uint64 { return k + 1 }, raw: func(r string) string { return r },
		},
		{
			name: "the key with another text",
			key:  func(k uint64) uint64 { return k }, raw: func(string) string { return keyEqB },
		},
		{
			name: "the key with a text that has the same length",
			key:  func(k uint64) uint64 { return k }, raw: strings.ToUpper,
		},
		{
			name: "the key 0 of the rules that are not indexed",
			key:  func(uint64) uint64 { return 0 },
			raw:  func(r string) string { return r },
		},
		{
			name: "a key that is not the one of any query",
			key:  func(uint64) uint64 { return 12345 }, raw: func(r string) string { return r },
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var count counter

			cache := newCache(&count)
			rules := load(t, cache, keyEqA)
			require.NotZero(t, (*rules)[0].hash)
			want := lookup(cache, rules, 0)
			require.NotNil(t, want)

			got := cache.Lookup(tt.key((*rules)[0].hash), tt.raw(*(*rules)[0].query))

			if tt.wantFound {
				assert.Same(t, want, got)
			} else {
				assert.Nil(t, got)
			}

			runtime.KeepAlive(rules)
		})
	}
}

// Every query hashes to the same value, the worst case of a 64-bit hash: no two queries may share a key or an
// evaluator,
// and releasing a list keeps the keys of the other.
func TestIndex_ForcedCollisions(t *testing.T) {
	t.Parallel()

	tests := []struct {
		hash func(string) uint64
		name string
	}{
		{name: "every query has the same hash", hash: func(string) uint64 { return 42 }},
		{name: "every query hashes to zero, the key of rules without a hash", hash: func(string) uint64 { return 0 }},
		{name: "every query hashes to the last key", hash: func(string) uint64 { return ^uint64(0) }},
		{name: "queries collide in pairs", hash: func(q string) uint64 { return uint64(len(q) % 2) }},
	}

	const queries = 10

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var count counter

			cache := newCache(&count, nikunjycache.WithHash(tt.hash))
			texts := make([]string, 0, queries)

			for i := range queries {
				texts = append(texts, fmt.Sprintf(`key eq "collide-%d"`, i))
			}

			// A second list with the same texts, in another order and in other strings, and a marker that only the
			// first list has: its key is released with the last key of the first list.
			reversed := make([]string, len(texts))
			for i, text := range texts {
				reversed[len(texts)-1-i] = strings.Clone(text)
			}

			const marker = `key eq "marker"`

			first := load(t, cache, append(slices(texts), marker)...)
			second := load(t, cache, reversed...)

			assertCollisionFree(t, cache, queries, first, second)

			markerHash := (*first)[queries].hash
			first = nil

			eventually(t, func() bool { return cache.Lookup(markerHash, marker) == nil },
				"the keys of the collected list must be released")

			for i := range *second {
				assert.NotNil(t, lookup(cache, second, i), "the other list keeps its keys")
			}

			runtime.KeepAlive(second)
			runtime.KeepAlive(first)
		})
	}
}

// assertCollisionFree checks that, over the lists, no key and no evaluator belongs to two texts, that every
// evaluator answers for its own text only, and that there are queries+1 keys and evaluators.
func assertCollisionFree(t *testing.T, cache *nikunjycache.Cache, queries int, lists ...*[]testRule) {
	t.Helper()

	keys := map[uint64]string{}
	evaluators := map[*parser.Evaluator]string{}

	for _, rules := range lists {
		for i := range *rules {
			text := *(*rules)[i].query
			evaluator := lookup(cache, rules, i)
			require.NotNil(t, evaluator)

			if other, ok := keys[(*rules)[i].hash]; ok {
				require.Equal(t, other, text, "a key must belong to one text")
			}

			keys[(*rules)[i].hash] = text

			if other, ok := evaluators[evaluator]; ok {
				require.Equal(t, other, text, "an evaluator must belong to one text")
			}

			evaluators[evaluator] = text

			for j := range queries {
				want := fmt.Sprintf("collide-%d", j)
				assert.Equal(t, text == fmt.Sprintf("key eq %q", want), applies(t, evaluator, want))
			}
		}
	}

	assert.Len(t, keys, queries+1)
	assert.Len(t, evaluators, queries+1)
	assert.NotContains(t, keys, uint64(0))
}

func slices(texts []string) []string { return append([]string(nil), texts...) }

// A rule is given a key when its query is a nikunjy query that was validated and is long enough, the cache has keys,
// and the text did not change while the rules were validated.
func TestIndex(t *testing.T) {
	t.Parallel()

	long := idList(200, -1, "")

	tests := []struct {
		name        string
		query       string
		opts        []nikunjycache.Option
		minLen      int
		changed     bool
		wantIndexed bool
	}{
		{name: "a query", query: keyEqA, minLen: 0, wantIndexed: true},
		{name: "a jsonlogic query", query: jsonQuery, minLen: 0},
		{
			name:        "a multi-line query is indexed by its text before trimming",
			query:       "key eq \n    \"a\"",
			wantIndexed: true,
		},
		{name: "a short query with the default length", query: keyEqA, minLen: 1024},
		{
			name:   "a query just under the length",
			query:  `key eq "` + strings.Repeat("a", 1024-len(`key eq ""`)-1) + `"`,
			minLen: 1024,
		},
		{
			name:        "a query of the length",
			query:       `key eq "` + strings.Repeat("a", 1024-len(`key eq ""`)) + `"`,
			minLen:      1024,
			wantIndexed: true,
		},
		{name: "a long query with the default length", query: long, minLen: 1024, wantIndexed: true},
		{
			name:  "keys are not saved when they cannot be released",
			query: keyEqA,
			opts:  []nikunjycache.Option{nikunjycache.WithKeys(false)},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var count counter

			cache := newCache(&count, append(tt.opts, nikunjycache.WithKeysMinQueryLen(tt.minLen))...)
			rules := load(t, cache, tt.query)

			assert.Equal(t, tt.wantIndexed, (*rules)[0].hash != 0)
			assert.Equal(t, tt.wantIndexed, lookup(cache, rules, 0) != nil)

			runtime.KeepAlive(rules)
		})
	}
}

// A rule of a list is left without a key when it is not validated: it has no evaluator, no query, or the text
// changed while the rules were validated.
func TestIndex_RulesThatAreNotValidated(t *testing.T) {
	t.Parallel()

	tests := []struct {
		// change prepares the rules between the retain and the index
		change func(rules *[]testRule)
		name   string
		// evaluator is whether the rule has an evaluator when it is indexed
		withoutEvaluator bool
	}{
		{name: "no evaluator", withoutEvaluator: true, change: func(*[]testRule) {}},
		{
			name:   "the text changed while the rules were validated",
			change: func(rules *[]testRule) { (*rules)[0].query = new(keyEqB) },
		},
		{name: "the rule has no query", change: func(rules *[]testRule) { (*rules)[0].query = nil }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var count counter

			cache := newCache(&count)
			rules := []testRule{{query: new(keyEqA)}}
			retained := nikunjycache.Retain(cache, access(), &rules, nil)

			var evaluators []*parser.Evaluator

			if tt.withoutEvaluator {
				evaluators = []*parser.Evaluator{nil}
			} else {
				evaluator, err := cache.Validate(keyEqA)
				require.NoError(t, err)

				evaluators = []*parser.Evaluator{evaluator}
			}

			tt.change(&rules)
			nikunjycache.Index(cache, access(), &rules, retained, evaluators)

			assert.Zero(t, rules[0].hash)
			runtime.KeepAlive(&rules)
		})
	}
}

// A query that has a key was validated: the next list that has it finds its evaluator by the key, with no parse and no
// lookup of its text.
func TestKnown(t *testing.T) {
	t.Parallel()

	query := idList(200, -1, "")

	tests := []struct {
		name string
		// loads is the number of lists that carry the query, loaded one after the other
		loads int
	}{
		{name: "first load: the query is parsed", loads: 1},
		{name: "second load: found by its key", loads: 2},
		{name: "many loads: found by their key", loads: 20},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var count counter

			cache := newCache(&count)
			lists := make([]*[]testRule, tt.loads)

			for i := range lists {
				lists[i] = load(t, cache, strings.Clone(query))
			}

			assert.Equal(t, int64(1), count.parses.Load(), "only the first load parses the query")

			first := lookup(cache, lists[0], 0)
			require.NotNil(t, first)

			for i := range lists {
				assert.Same(t, first, lookup(cache, lists[i], 0), "one evaluator for the query")
				assert.Equal(t, (*lists[0])[0].hash, (*lists[i])[0].hash)
				assert.True(t, applies(t, first, "user-0000199"))
				assert.False(t, applies(t, first, "nobody"))
			}

			runtime.KeepAlive(lists)
			clear(lists)

			eventually(t, func() bool { return !count.cached(cache, evalcore.StrTrim(query)) },
				"every reference must be released once the lists are collected")
		})
	}
}

// A list that carries a known query and is not validated to the end (the flag is invalid) takes a reference to the
// key, and releases it once, when it is collected.
func TestKnown_ListThatIsNotIndexed(t *testing.T) {
	t.Parallel()

	var count counter

	cache := newCache(&count)
	query, marker := idList(200, -1, ""), idList(200, 100, "marker")
	valid := load(t, cache, strings.Clone(query))

	// the marker is held by a list that is collected first: only the invalid list keeps it
	lists := []*[]testRule{
		load(t, cache, strings.Clone(marker)),                                     // the holder
		{{query: new(strings.Clone(query))}, {query: new(strings.Clone(marker))}}, // the invalid list
	}
	markerHash, markerText := (*lists[0])[0].hash, *(*lists[0])[0].query

	known := nikunjycache.Known(cache, access(), lists[1])
	require.NotNil(t, known[0].Evaluator)
	require.NotNil(t, known[1].Evaluator)

	lists[0] = nil

	runtime.GC()

	require.NotNil(t, cache.Lookup(markerHash, markerText), "the invalid list keeps the key of the marker")

	lists[1] = nil

	eventually(t, func() bool { return cache.Lookup(markerHash, markerText) == nil },
		"the invalid list releases its references when it is collected")

	assert.NotNil(t, lookup(cache, valid, 0), "the query is still found by the valid list")
	runtime.KeepAlive(valid)
	runtime.KeepAlive(lists)
}

func TestCache_Reset(t *testing.T) {
	t.Parallel()

	var count counter

	cache := newCache(&count)
	before := load(t, cache, keyEqA, keyEqB)
	require.NotNil(t, lookup(cache, before, 0))

	cache.Reset()

	assert.Nil(t, lookup(cache, before, 0), "a reset drops the keys")
	assert.False(t, count.cached(cache, keyEqA), "and the evaluators")

	// the rule lists that were validated keep working: a key that no longer leads to an evaluator falls back to Get
	evaluator, err := cache.Get(keyEqA)
	require.NoError(t, err)
	assert.True(t, applies(t, evaluator, "a"))

	// the same queries are validated again, and the cleanup of the lists of the earlier epoch must not release them
	after := load(t, cache, keyEqA, keyEqB)
	sentinel := make(chan struct{})

	runtime.AddCleanup(new(testRule), func(done chan struct{}) { close(done) }, sentinel)

	runtime.KeepAlive(before)

	before = nil

	eventually(t, func() bool {
		select {
		case <-sentinel:
			return true
		default:
			return false
		}
	}, "the cleanups run")

	runtime.GC()
	runtime.GC()

	for i := range *after {
		assert.NotNil(t, lookup(cache, after, i), "the key of the rules validated after the reset stays")
	}

	assert.True(t, count.cached(cache, keyEqA))
	runtime.KeepAlive(after)
	runtime.KeepAlive(before)
}

// The hash of the queries: a different text has a different key, and the key of a text is the same each time it is indexed.
func TestIndex_Keys(t *testing.T) {
	t.Parallel()

	long := strings.Repeat("0123456789abcdef", 8)

	tests := []struct {
		name string
		a, b string
		// wantEqual is whether the two queries must have the same key.
		wantEqual bool
	}{
		{name: "same text in two strings", a: strings.Clone(long), b: strings.Clone(long), wantEqual: true},
		{name: "a zero byte and two", a: "\x00", b: "\x00\x00"},
		{name: "a text and the text with a zero byte", a: "abc", b: "abc\x00"},
		{name: "one byte of a short text", a: keyEqA, b: keyEqB},
		{name: "one byte of a long text, first block", a: long, b: "1" + long[1:]},
		{name: "one byte of a long text, middle", a: long, b: long[:50] + "X" + long[51:]},
		{name: "one byte of a long text, tail", a: long, b: long[:len(long)-1] + "X"},
		{
			name: "swapped blocks of 8 bytes",
			a:    long[:8] + "ABCDEFGH" + long[16:],
			b:    "ABCDEFGH" + long[8:16] + long[16:],
		},
		{name: "case", a: keyEqA, b: `KEY eq "a"`},
		{name: "whitespace", a: keyEqA, b: `key  eq "a"`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var (
				count counter
				keep  []*[]testRule
			)

			cache := newCache(&count)
			rules := load(t, cache, `key eq "a"`)

			keyOf := func(text string) uint64 {
				indexed := []testRule{{query: &text}}
				retained := nikunjycache.Retain(cache, access(), &indexed, nil)
				nikunjycache.Index(cache, access(), &indexed, retained, []*parser.Evaluator{lookup(cache, rules, 0)})
				keep = append(keep, &indexed)

				return indexed[0].hash
			}

			assert.Equal(t, tt.wantEqual, keyOf(tt.a) == keyOf(tt.b))

			first := keyOf(tt.a)
			assert.Equal(t, first, keyOf(tt.a), "the key of a text is the same every time it is indexed")
			runtime.KeepAlive(keep)
			runtime.KeepAlive(rules)
		})
	}

	t.Run("every length from 1 to 100 has a different key", func(t *testing.T) {
		t.Parallel()

		var count counter

		cache := newCache(&count)
		dummy := load(t, cache, keyEqA)
		seen := map[uint64]int{}

		for length := 1; length <= 100; length++ {
			text := strings.Repeat("a", length)
			indexed := []testRule{{query: &text}}
			retained := nikunjycache.Retain(cache, access(), &indexed, nil)
			nikunjycache.Index(cache, access(), &indexed, retained, []*parser.Evaluator{lookup(cache, dummy, 0)})

			other, collided := seen[indexed[0].hash]
			assert.False(t, collided, "lengths %d and %d have the same key", other, length)
			seen[indexed[0].hash] = length
			runtime.KeepAlive(&indexed)
		}
	})
}

// released is whether the cleanups have dropped the key of text: it collects garbage until they have.
func released(cache *nikunjycache.Cache, key uint64, text string) bool {
	for range 10000 {
		runtime.GC()

		if cache.Lookup(key, text) == nil {
			return true
		}

		runtime.Gosched()
	}

	return false
}

// When two texts collide, the second one is keyed after the first. Releasing the first must not hide the second: the
// text keeps its one key, and the texts that are loaded after it are found as well.
func TestIndex_CollidingKeyAfterRelease(t *testing.T) {
	t.Parallel()

	const (
		first  = `key eq "first"`
		second = `key eq "second"`
		third  = `key eq "third"`
	)

	var count counter

	cache := newCache(&count, nikunjycache.WithHash(func(string) uint64 { return 42 }))

	one := load(t, cache, first)
	two := load(t, cache, second)
	require.NotEqual(t, (*one)[0].hash, (*two)[0].hash, "the colliding texts have two keys")

	firstKey, secondKey := (*one)[0].hash, (*two)[0].hash
	one = nil

	require.True(t, released(cache, firstKey, first), "the key of the collected list is released")

	again := load(t, cache, second)
	assert.Equal(t, secondKey, (*again)[0].hash, "a text that has a key is not given another one")
	assert.NotNil(t, lookup(cache, again, 0))

	more := load(t, cache, third)

	for _, rules := range []*[]testRule{two, again, more} {
		assert.NotNil(t, lookup(cache, rules, 0))
	}

	assert.NotEqual(t, (*more)[0].hash, secondKey)

	runtime.KeepAlive(one)
	runtime.KeepAlive(two)
	runtime.KeepAlive(again)
	runtime.KeepAlive(more)
}

// Random loads and releases of colliding texts agree with a plain map of the texts that are loaded.
func TestIndex_CollidingKeysAgreeWithAModel(t *testing.T) {
	t.Parallel()

	const (
		operations = 5000
		texts      = 8
	)

	type held struct {
		rules *[]testRule
		text  string
	}

	var count counter

	cache := newCache(&count, nikunjycache.WithHash(func(string) uint64 { return 42 }))
	random := rand.New(rand.NewPCG(1, 2))
	model := map[string][]held{} // the lists that hold each text
	keyOf := map[string]uint64{}

	for step := range operations {
		text := fmt.Sprintf(`key eq "collide-%d"`, random.IntN(texts))

		switch holders := model[text]; {
		case random.IntN(2) == 0 || len(holders) == 0: // load
			rules := load(t, cache, strings.Clone(text))
			if len(holders) > 0 {
				require.Equal(t, keyOf[text], (*rules)[0].hash, "step %d: a text has one key", step)
			}

			keyOf[text] = (*rules)[0].hash
			model[text] = append(holders, held{rules: rules, text: text})
		default: // release the last list of the text
			last := len(holders) - 1
			holders[last] = held{}
			model[text] = holders[:last]

			if last == 0 {
				require.True(t, released(cache, keyOf[text], text), "step %d: the last list released its key", step)
				delete(model, text)
			}
		}

		seen := map[uint64]string{}

		for held, lists := range model {
			for _, list := range lists {
				require.NotNil(t, lookup(cache, list.rules, 0), "step %d: %s is found", step, held)
			}

			key := keyOf[held]
			require.NotContains(t, seen, key, "step %d: a key leads to one text", step)
			seen[key] = held
		}
	}

	for _, lists := range model {
		runtime.KeepAlive(lists)
	}
}
