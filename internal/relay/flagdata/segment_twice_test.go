package flagdata_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
)

// A segments file that defines a name twice is not refused: the relay loads and serves the first definition. Any other
// problem refuses the file as before.
func TestConsumer_Handle_SegmentsFileDefinesANameTwice(t *testing.T) {
	t.Parallel()

	const (
		first  = "alice"
		second = "bob"
		head   = "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n"
		alice  = "  - {name: beta, members: [alice]}\n"
		bob    = "  - {name: beta, members: [bob]}\n"
		bad    = head + alice + "  - {name: beta}\n"
		flags  = "f:\n  variations: {on: true, off: false}\n" +
			"  targeting:\n    - {name: beta, query: 'targetingKey in segment(\"beta\")', variation: on}\n" +
			"  defaultRule: {variation: off}\n"
	)

	event := func(segments string) flagsource.Event {
		out := setEvent(setOne, keyedBody(namedSeg), map[string]string{fileA: flags})
		out.Marker = segments
		out.Files = append(out.Files, flagsource.File{
			Ref: ref(fileSeg), Kind: flagsource.FileSegments, Marker: segments, Bytes: []byte(segments),
		})

		return out
	}

	tests := []struct {
		name         string
		files        []string
		wantMembers  []string // of alice and bob, the ones that the flag set serves as members
		wantFlagSets int
		wantInvalid  int
	}{
		{name: "at the start", files: []string{head + alice + bob}, wantFlagSets: 1, wantMembers: []string{first}},
		{
			name: "in the other order", files: []string{head + bob + alice}, wantFlagSets: 1,
			wantMembers: []string{second},
		},
		{
			name: "on a reload", files: []string{head + alice, head + bob + alice}, wantFlagSets: 1,
			wantMembers: []string{second},
		},
		{name: "with another problem", files: []string{bad}, wantInvalid: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newRig(t)

			for _, file := range tt.files {
				rig.feed(event(file), pass(setOne))
			}

			status := rig.cons.Status()
			assert.Equal(t, tt.wantFlagSets, status.FlagSets)
			assert.Equal(t, tt.wantInvalid, status.InvalidCount, "%v", status.Invalid)

			svc := flagdef.NewService()
			t.Cleanup(svc.Close)

			builder := flagruntime.NewBuilder(svc, flagruntime.BuilderOptions{})
			eval := flagruntime.NewEvaluator(svc, nil)

			var runtime *flagruntime.Runtime

			for _, content := range rig.rec.all() {
				built, err := builder.Build(t.Context(), content)
				require.NoError(t, err)
				builder.Commit(built)

				runtime = built.Runtime
			}

			var members []string

			if tt.wantFlagSets > 0 {
				require.NotNil(t, runtime)

				for _, id := range []string{first, second} {
					got, err := eval.BoolVariationDetails(
						t.Context(), runtime.FlagSets[setName], "f", ffcontext.NewEvaluationContext(id), false)
					require.NoError(t, err)

					if got.Value {
						members = append(members, id)
					}
				}
			}

			assert.Equal(t, tt.wantMembers, members)
		})
	}
}
