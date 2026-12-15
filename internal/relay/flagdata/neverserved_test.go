package flagdata_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
)

// A flag set file that was never served and is bad (its bytes do not parse, or it cannot be read now) is left out:
// the other flag sets of its source are served from the first pass and keep updating, the bad one is told once and
// shown by the status, it is served as soon as it is good, and it keeps its flags when it turns bad afterwards.
func TestConsumer_Handle_ABadFlagSetFileThatWasNeverServedLeavesTheOthers(t *testing.T) {
	t.Parallel()

	const (
		fileGood = "sets/a.yaml"
		fileBad  = "sets/b.yaml"
		bodyBad  = "apiKeys: [k2]\nflags:\n  - {key: flags/b.yaml}\n"
	)

	tests := []struct {
		name      string
		wantKind  string
		bad       flagsource.Event
		wantFirst int
	}{
		{
			name: "a read that failed", bad: unreadableAt(fileBad), wantKind: "unreadable", wantFirst: 1,
		},
		{
			name: "a file that does not parse", bad: setEvent(fileBad, brokenA, nil), wantKind: "invalid", wantFirst: 0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig, logs := newLoggedRig(t)

			// cold start: the good set is served and the relay is ready
			rig.feed(setWith(fileGood, "a"), tt.bad, pass(fileGood, fileBad))

			status := rig.cons.Status()
			assert.True(t, status.Ready, "the only problem is a flag set file that was never served")
			assert.Equal(t, 1, status.FlagSets)
			assert.Empty(t, status.Incomplete, "no source is incomplete")

			prob := invalid(t, &status, fileBad)
			assert.Equal(t, tt.wantKind, string(prob.Kind))
			assert.False(t, prob.KeptPrevious)
			assert.Equal(t, tt.wantFirst, logs.warnings(t), "invalid content waits for a second pass, the rest is told")

			// the same state at every later pass is not told again
			rig.feed(tt.bad, pass(fileGood, fileBad), pass(fileGood, fileBad))
			assert.Equal(t, 1, logs.warnings(t), "told once, not at every pass")

			// the good set goes on updating
			updated := setEvent(fileGood, "apiKeys: [k1]\nflags:\n  - {key: flags/a.yaml}\n",
				map[string]string{"flags/a.yaml": flagFile(2)})
			rig.feed(updated, pass(fileGood, fileBad))
			assert.Equal(t, 1, rig.cons.Status().FlagSets)
			assert.Equal(t, 1, logs.warnings(t))

			// the bad file becomes good: it is served at once
			becomesGood := setEvent(fileBad, bodyBad, map[string]string{"flags/b.yaml": flagFile(3)})
			rig.feed(becomesGood, pass(fileGood, fileBad))

			status = rig.cons.Status()
			assert.Equal(t, 2, status.FlagSets)
			assert.Empty(t, status.Invalid)

			// and it keeps its last good flags when its file fails afterwards
			rig.feed(unreadableAt(fileBad), pass(fileGood, fileBad))

			status = rig.cons.Status()
			assert.Equal(t, 2, status.FlagSets)
			require.Len(t, status.Invalid, 1)
			assert.True(t, invalid(t, &status, fileBad).KeptPrevious)
		})
	}
}
