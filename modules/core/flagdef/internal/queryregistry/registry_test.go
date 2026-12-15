package queryregistry_test

import (
	"runtime"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/flagdef/internal/queryregistry"
)

const (
	betaQuery   = `plan eq "pro" and segment("beta")`
	otherQuery  = `segment("other")`
	thirdQuery  = `segment("third")`
	reject      = "reject"
	waitTimeout = 10 * time.Second
	waitTick    = 10 * time.Millisecond
)

type rule struct {
	query    *string
	disabled bool
}

type compiled struct{ raw string }

// recorder compiles the queries, and keeps the texts it was asked to compile.
type recorder struct{ texts []string }

func (r *recorder) compile(raw string) (*compiled, bool) {
	r.texts = append(r.texts, raw)

	return &compiled{raw: raw}, raw != reject
}

func queryOf(r *rule) (string, bool) {
	if r.disabled || r.query == nil {
		return "", false
	}

	return *r.query, true
}

func rulesOf(queries ...string) *[]rule {
	rules := make([]rule, 0, len(queries))
	for i := range queries {
		rules = append(rules, rule{query: &queries[i]})
	}

	return &rules
}

// loadedOf is, for each query, whether the registry has it, which also checks the compiled form it gives.
func loadedOf(tb testing.TB, registry *queryregistry.Registry[compiled], queries ...string) map[string]bool {
	tb.Helper()

	out := make(map[string]bool, len(queries))

	for _, query := range queries {
		got, ok := registry.Load(query)
		if ok {
			assert.Equal(tb, query, got.raw)
		}

		out[query] = ok
	}

	return out
}

// eventually collects the garbage until the condition holds.
func eventually(t *testing.T, condition func() bool, msg string) {
	t.Helper()
	require.Eventually(t, func() bool {
		runtime.GC()

		return condition()
	}, waitTimeout, waitTick, msg)
}

func TestRetain(t *testing.T) {
	t.Parallel()

	disabled, noQuery := rule{query: new(betaQuery), disabled: true}, rule{}

	tests := []struct {
		rules        *[]rule
		wantLoaded   map[string]bool
		name         string
		wantCompiled []string
		wantLen      int
	}{
		{
			name:  "the queries of the rules are compiled and kept",
			rules: rulesOf(betaQuery, otherQuery),
			wantCompiled: []string{
				betaQuery,
				otherQuery,
			},
			wantLoaded: map[string]bool{betaQuery: true, otherQuery: true},
			wantLen:    2,
		},
		{
			name:         "a query that two rules share is compiled for each rule, kept once",
			rules:        rulesOf(betaQuery, betaQuery),
			wantCompiled: []string{betaQuery, betaQuery},
			wantLoaded:   map[string]bool{betaQuery: true},
			wantLen:      1,
		},
		{
			name:         "a rule that is left out is not compiled",
			rules:        &[]rule{disabled, noQuery, {query: new(otherQuery)}},
			wantCompiled: []string{otherQuery},
			wantLoaded:   map[string]bool{betaQuery: false, otherQuery: true},
			wantLen:      1,
		},
		{
			name: "a query that compile does not keep is not kept", rules: rulesOf(reject, betaQuery),
			wantCompiled: []string{reject, betaQuery}, wantLoaded: map[string]bool{reject: false, betaQuery: true},
			wantLen: 1,
		},
		{name: "no rules", rules: nil, wantLoaded: map[string]bool{betaQuery: false}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var (
				registry queryregistry.Registry[compiled]
				rec      recorder
			)

			queryregistry.Retain(&registry, tt.rules, queryOf, rec.compile)

			assert.Equal(t, tt.wantCompiled, rec.texts)

			queries := make([]string, 0, len(tt.wantLoaded))
			for query := range tt.wantLoaded {
				queries = append(queries, query)
			}

			assert.Equal(t, tt.wantLoaded, loadedOf(t, &registry, queries...))
			assert.Equal(t, tt.wantLen, registry.Len())
			runtime.KeepAlive(tt.rules)
		})
	}
}

// lists is retained, then the lists at the positions of dropped are collected. The first query of each list is
// only in that list.
func TestRegistry_ReleasesWithItsLists(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantLoaded map[string]bool
		name       string
		lists      [][]string
		dropped    []int
	}{
		{
			name:  "a query of a collected list is released, the one of a kept list stays",
			lists: [][]string{{"a1", betaQuery}, {"b1", otherQuery}}, dropped: []int{0},
			wantLoaded: map[string]bool{"a1": false, betaQuery: false, "b1": true, otherQuery: true},
		},
		{
			name:  "a query that two lists share stays until both are collected",
			lists: [][]string{{"a1", betaQuery}, {"b1", betaQuery}}, dropped: []int{0},
			wantLoaded: map[string]bool{"a1": false, "b1": true, betaQuery: true},
		},
		{
			name:  "a query that two lists share is released with the last one",
			lists: [][]string{{"a1", betaQuery}, {"b1", betaQuery}}, dropped: []int{0, 1},
			wantLoaded: map[string]bool{"a1": false, "b1": false, betaQuery: false},
		},
		{
			name:  "a query that a list holds twice is released with the list",
			lists: [][]string{{"a1", thirdQuery, thirdQuery}}, dropped: []int{0},
			wantLoaded: map[string]bool{"a1": false, thirdQuery: false},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var (
				registry queryregistry.Registry[compiled]
				rec      recorder
			)

			owners := make([]*[]rule, len(tt.lists))
			queries := make([]string, 0, len(tt.wantLoaded))

			for i, list := range tt.lists {
				owners[i] = rulesOf(list...)
				queryregistry.Retain(&registry, owners[i], queryOf, rec.compile)
			}

			for query := range tt.wantLoaded {
				queries = append(queries, query)
			}

			for _, i := range tt.dropped {
				owners[i] = nil
			}

			// A release drops the texts of a list one after the other while Load takes no lock, so the first text
			// gone does not mean the others are: wait for the whole expected state.
			eventually(t, func() bool {
				for _, query := range queries {
					_, ok := registry.Load(query)
					if ok != tt.wantLoaded[query] {
						return false
					}
				}

				return true
			}, "the queries of a collected list must be released")

			assert.Equal(t, tt.wantLoaded, loadedOf(t, &registry, queries...))
			runtime.KeepAlive(owners)
		})
	}
}

func TestRegistry_Reset(t *testing.T) {
	t.Parallel()

	var (
		registry queryregistry.Registry[compiled]
		rec      recorder
	)

	before := rulesOf(betaQuery)
	queryregistry.Retain(&registry, before, queryOf, rec.compile)
	require.Equal(t, map[string]bool{betaQuery: true}, loadedOf(t, &registry, betaQuery))

	registry.Reset()
	assert.Equal(t, map[string]bool{betaQuery: false}, loadedOf(t, &registry, betaQuery), "a reset drops everything")
	assert.Zero(t, registry.Len())

	// the same query is retained again, by a list of the new epoch
	after := rulesOf(betaQuery)
	queryregistry.Retain(&registry, after, queryOf, rec.compile)

	// the cleanup of the list of the earlier epoch must not release what the new list retained
	sentinel := make(chan struct{})
	collected := func() {
		runtime.AddCleanup(new(compiled), func(done chan struct{}) { close(done) }, sentinel)
	}
	collected()

	before = nil

	eventually(t, func() bool {
		select {
		case <-sentinel:
			return true
		default:
			return false
		}
	}, "the cleanups run")

	assert.Equal(t, map[string]bool{betaQuery: true}, loadedOf(t, &registry, betaQuery))
	runtime.KeepAlive(after)
	runtime.KeepAlive(before)
}
