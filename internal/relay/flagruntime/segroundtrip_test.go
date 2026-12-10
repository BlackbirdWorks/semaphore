package flagruntime_test

import (
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
)

const segmentsFlag = "many-flag"

// manySegments is a segments file of n lookup segments, set and keys layouts alternating, and a flag that names them
// all, one in each rule. The names are seg0 to seg<n-1>.
func manySegments(n int) (string, string) {
	var doc, rules strings.Builder

	_, _ = doc.WriteString(segHeader)

	for i := range n {
		name := "seg" + strconv.Itoa(i)
		layout := "set"

		if i%2 == 1 {
			layout = "keys"
		}

		_, _ = doc.WriteString(
			"  - name: " + name + "\n    connection: audiences\n    mode: lookup\n    layout: " + layout + "\n",
		)
		_, _ = rules.WriteString("    - {name: r" + strconv.Itoa(i) + ", query: 'targetingKey in segment(\"" + name +
			"\")', variation: on}\n")
	}

	flag := segmentsFlag + ":\n  variations: {on: true, off: false}\n  targeting:\n" + rules.String() +
		"  defaultRule: {name: default, variation: off}\n"

	return doc.String(), flag
}

// One evaluation of a flag that names many lookup segments of both layouts makes one call to the store for all of
// them, with the cache of the segments in front: a cached answer is not asked again, and an evaluation whose answers
// are all cached makes no call.
func TestOneEvaluationIsOneCallToTheStore(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		wantCalls []int // the calls to the store after each evaluation, in total
		targets   []string
		segments  int
	}{
		{name: "one segment", segments: 1, targets: []string{memberAlice, memberAlice}, wantCalls: []int{1, 1}},
		{name: "three segments", segments: 3, targets: []string{memberAlice, memberAlice}, wantCalls: []int{1, 1}},
		{name: "ten segments", segments: 10, targets: []string{memberAlice, memberAlice}, wantCalls: []int{1, 1}},
		{
			name: "ten segments, another member", segments: 10,
			targets: []string{memberAlice, memberBob, memberBob}, wantCalls: []int{1, 2, 2},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			doc, flag := manySegments(tt.segments)
			members := map[string][]string{}

			for i := range tt.segments {
				members["seg"+strconv.Itoa(i)] = []string{memberAlice}
			}

			source := segmenttest.NewMemorySource(members)
			env := &segmentruntime.Env{Binder: &memBinder{source: source}}
			content := content(1, objs{
				"f1":      obj(flagruntime.KindFlags, []byte(flag)),
				segObject: segObj(doc),
				setsName: setsObj(t, flagspec.FlagSet{
					Name: "a", Sources: src("f1"), SegmentSources: []string{segObject}, APIKeys: []string{keyA},
				}),
			})
			set := buildAndCommit(t, viewBuilderWith(t, env), content).Runtime.FlagSets["a"]
			eval := flagruntime.NewEvaluator(newService(t), nil)

			for i, target := range tt.targets {
				got, err := eval.BoolVariationDetails(t.Context(), set, segmentsFlag,
					ffcontext.NewEvaluationContext(target), false)

				require.NoError(t, err)
				assert.Equal(t, target == memberAlice, got.Value, "evaluation %d", i)
				assert.Equal(t, tt.wantCalls[i], source.Calls(segmenttest.OpContains), "calls after evaluation %d", i)
			}
		})
	}
}
