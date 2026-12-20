package flagruntime_test

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
)

// prefetchFlag is a flag with the rule given as its query, for the prefetch tests.
func prefetchFlag(name, query string) string {
	return name + ":\n  variations: {on: true, off: false}\n  targeting:\n    - {name: rule, query: '" + query +
		"', variation: on}\n  defaultRule: {name: default, variation: off}\n"
}

// anyOfAttributes is the query that is true when any of the attributes a0 to a<count-1> is a member of the segment.
func anyOfAttributes(count int) string {
	terms := make([]string, 0, count)
	for i := range count {
		terms = append(terms, "a"+strconv.Itoa(i)+` in segment("audience")`)
	}

	return strings.Join(terms, " or ")
}

// askedSource records the identifiers of the lookups that reach the store.
type askedSource struct {
	*segmenttest.MemorySource

	asked []string
	mu    sync.Mutex
}

func (a *askedSource) Contains(ctx context.Context, lookups []segment.Lookup) error {
	a.mu.Lock()

	for i := range lookups {
		a.asked = append(a.asked, lookups[i].ID)
	}

	a.mu.Unlock()

	err := a.MemorySource.Contains(ctx, lookups)
	if err != nil {
		return fmt.Errorf("memory source: %w", err)
	}

	return nil
}

func (a *askedSource) ids() []string {
	a.mu.Lock()
	defer a.mu.Unlock()

	return slices.Clone(a.asked)
}

// askedBinder binds the connection to an [askedSource].
type askedBinder struct{ source *askedSource }

func (b askedBinder) Bind(string, []segmentruntime.BoundDefinition) (*segmentruntime.Binding, error) {
	return &segmentruntime.Binding{
		Provider: b.source, Versioner: b.source.MemorySource, Source: b.source.MemorySource,
	}, nil
}

// The batch of the memberships of a flag gives the same answers whatever its size (a few lookups are scanned, many are
// indexed) and however the rules name their terms: no dynamic segment, one, a term named twice, a static and a dynamic
// segment, and more terms than a small batch holds.
func TestPrefetchAnswersEqualForEveryBatchShape(t *testing.T) {
	t.Parallel()

	eval := flagruntime.NewEvaluator(newService(t), nil)

	flags := prefetchFlag(kindNone, `targetingKey in segment("beta")`) +
		prefetchFlag("solo", `targetingKey in segment("audience")`) +
		prefetchFlag("twice", `targetingKey in segment("audience") or targetingKey in segment("audience")`) +
		prefetchFlag("mixed", `targetingKey in segment("beta") or targetingKey in segment("audience")`) +
		prefetchFlag("few", anyOfAttributes(3)) +
		prefetchFlag("many", anyOfAttributes(12))

	tests := []struct {
		attrs     map[string]string
		name      string
		flag      string
		target    string
		wantAsked []string
		wantCalls int
		wantValue bool
	}{
		{name: "no dynamic segment", flag: kindNone, target: memberAlice, wantValue: true},
		{
			name: "one, a member", flag: "solo", target: carolKey,
			wantValue: true, wantCalls: 1, wantAsked: []string{carolKey},
		},
		{
			name: "one, not a member", flag: "solo", target: memberBob,
			wantCalls: 1, wantAsked: []string{memberBob},
		},
		{
			name: "a term named twice", flag: "twice", target: carolKey,
			wantValue: true, wantCalls: 1, wantAsked: []string{carolKey},
		},
		{
			name: "static and dynamic, static member", flag: "mixed", target: memberAlice,
			wantValue: true, wantCalls: 1, wantAsked: []string{memberAlice},
		},
		{
			name: "static and dynamic, dynamic member", flag: "mixed", target: carolKey,
			wantValue: true, wantCalls: 1, wantAsked: []string{carolKey},
		},
		{
			name: "a few attributes, the last one a member", flag: "few", target: memberBob,
			attrs:     map[string]string{"a0": "x0", "a1": "x1", "a2": carolKey},
			wantValue: true, wantCalls: 1, wantAsked: []string{"x0", "x1", carolKey},
		},
		{
			name: "a few attributes, two equal", flag: "few", target: memberBob,
			attrs:     map[string]string{"a0": "x0", "a1": "x0", "a2": "x1"},
			wantCalls: 1, wantAsked: []string{"x0", "x1"},
		},
		{
			name: "many attributes, the last one a member", flag: "many", target: memberBob,
			attrs: map[string]string{
				"a0": "x0", "a1": "x1", "a2": "x2", "a3": "x3", "a4": "x4", "a5": "x5", "a6": "x6", "a7": "x7",
				"a8": "x8", "a9": "x9", "a10": "x10", "a11": carolKey,
			},
			wantValue: true, wantCalls: 1,
			wantAsked: []string{"x0", "x1", "x2", "x3", "x4", "x5", "x6", "x7", "x8", "x9", "x10", carolKey},
		},
		{
			name: "many attributes, equal ones asked once", flag: "many", target: memberBob,
			attrs: map[string]string{
				"a0": "x0", "a1": "x0", "a2": "x0", "a3": "x1", "a4": "x1", "a5": "x2", "a6": "x2", "a7": "x3",
				"a8": "x3", "a9": "x4", "a10": "x4", "a11": "x5",
			},
			wantCalls: 1, wantAsked: []string{"x0", "x1", "x2", "x3", "x4", "x5"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			source := &askedSource{
				MemorySource: segmenttest.NewMemorySource(map[string][]string{audienceSegmentName: {carolKey}}),
			}
			env := &segmentruntime.Env{Binder: askedBinder{source: source}}

			built := buildAndCommit(t, viewBuilderWith(t, env), content(1, objs{
				"f1":      obj(flagruntime.KindFlags, []byte(flags)),
				segObject: segObj(audienceDoc(connAudiences, "lookup") + "    lru: {enabled: false}\n"),
				setsName: setsObj(t, flagspec.FlagSet{
					Name: "a", Sources: src("f1"), SegmentSources: []string{segObject}, APIKeys: []string{keyA},
				}),
			}))

			builderCtx := ffcontext.NewEvaluationContextBuilder(tt.target)
			for name, value := range tt.attrs {
				builderCtx.AddCustom(name, value)
			}

			set := built.Runtime.FlagSets["a"]

			got, err := eval.BoolVariationDetails(t.Context(), set, tt.flag, builderCtx.Build(), false)
			require.NoError(t, err)

			assert.Equal(t, tt.wantValue, got.Value)
			assert.Equal(t, segment.StatusHealthy, got.SegmentStatus, "a healthy store")
			assert.Equal(t, tt.wantCalls, source.Calls(segmenttest.OpContains), "one batch or none")
			assert.ElementsMatch(t, tt.wantAsked, source.ids(), "every question once")
		})
	}
}
