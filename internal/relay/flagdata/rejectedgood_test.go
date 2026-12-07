package flagdata_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagdata"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
)

const threeFileSet = "apiKeys: [key-a]\nflags:\n" +
	"  - {key: flags/a.yaml}\n  - {key: flags/b.yaml}\n  - {key: flags/c.yaml}\n"

// servesVariation tells whether the last generation serves a flag file whose variation has the value.
func servesVariation(t *testing.T, rec *recorder, value int) bool {
	t.Helper()

	want := flagFile(value)

	objects := lastContent(t, rec).Objects
	for name := range objects {
		obj := objects[name]
		if obj.Kind == flagruntime.KindFlags && string(obj.Bytes) == want {
			return true
		}
	}

	return false
}

// The last good content of a file is the content of a generation that was served: a version that was built but whose
// generation was refused never becomes the content that a later failing file falls back to.
func TestConsumer_Handle_RefusedGenerationIsNotLastGood(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// key is the flag set file of pass 1 and of the failing pass 3.
		key string
		// goneBefore is a flag set file that is gone before pass 3.
		goneBefore string
		// rejected feeds the pass whose generation is refused, after a good pass 1 with a=1, b=1.
		rejected func(rig *rig)
		config   flagdata.Config
	}{
		{
			name:   "limit of objects",
			key:    setOne,
			config: flagdata.Config{MaxObjects: 3},
			rejected: func(rig *rig) {
				files := map[string]string{fileA: flagFile(2), fileB: flagFile(1), "flags/c.yaml": flagFile(1)}
				rig.feed(setEvent(setOne, threeFileSet, files), pass(setOne))
			},
		},
		{
			name: "claim lost to an earlier flag set file",
			key:  setTwo, goneBefore: setOne,
			rejected: func(rig *rig) {
				rig.feed(
					setEvent(setOne, setNoName, map[string]string{fileA: flagFile(9)}),
					setEvent(setTwo, twoFileSet, map[string]string{fileA: flagFile(2), fileB: flagFile(1)}),
					pass(setOne, setTwo),
				)
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			rec := &recorder{}
			clk := newFakeClock()
			conf := test.config
			conf.Applier, conf.Now = rec, clk.Now
			rig := &rig{cons: flagdata.New(&conf), rec: rec, clk: clk}

			key := test.key

			rig.feed(setEvent(key, twoFileSet, map[string]string{fileA: flagFile(1), fileB: flagFile(1)}), pass(key))
			require.True(t, servesVariation(t, rec, 1))

			test.rejected(rig)

			// pass 3: the file a fails to read; the set it belongs to is the only one left
			if test.goneBefore != "" {
				gone := &flagsource.Event{Kind: flagsource.KindGone, Set: ref(test.goneBefore)}
				rig.cons.Handle(context.Background(), gone)
			}

			failed := setEvent(key, twoFileSet, map[string]string{fileB: flagFile(1)})
			failure := flagsource.FileFailure{Ref: ref(fileA), Kind: flagsource.FileFlags}
			failure.Reason = flagsource.ReasonUnavailable
			failure.Detail = "down"
			failed.Failed = []flagsource.FileFailure{failure}
			rig.feed(failed, pass(key))

			served := servesVariation(t, rec, 1)
			assert.True(t, served, "the failing file serves the content of the generation that was served")
			assert.False(t, servesVariation(t, rec, 2), "the content of a refused generation is never served")
		})
	}
}

const oneFileSetB = "apiKeys: [key-a]\nflags:\n  - {key: flags/b.yaml}\n"

// A file that leaves the definition leaves at once, also when the flag set file cannot be built at that moment: its
// old content never serves again when the file is named later and cannot be read.
func TestConsumer_Handle_RemovedFileStaysGoneAfterFailedBuild(t *testing.T) {
	t.Parallel()

	rig := newRig(t)

	rig.feed(setEvent(setOne, twoFileSet, map[string]string{fileA: flagFile(5), fileB: flagFile(1)}), pass(setOne))
	require.True(t, servesVariation(t, rig.rec, 5))

	// the definition drops a and b is invalid: nothing of the flag set file is usable
	rig.feed(setEvent(setOne, oneFileSetB, map[string]string{fileB: invalidFlagFile}), pass(setOne))

	// a is named again but cannot be read; b loads with new content
	failed := setEvent(setOne, twoFileSet, map[string]string{fileB: flagFile(2)})
	failed.Failed = []flagsource.FileFailure{{
		Ref: ref(fileA), Kind: flagsource.FileFlags, Reason: flagsource.ReasonUnavailable, Detail: "down", Position: 0,
	}}
	rig.feed(failed, pass(setOne))

	assert.True(t, servesVariation(t, rig.rec, 2))
	assert.False(t, servesVariation(t, rig.rec, 5), "the content of a removed file does not come back")
}
