package flagruntime_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagruntime"
	"github.com/blackbirdworks/semaphore/controlplane"
)

// An object that carries the tree of its bytes is read from the tree, and gives what the bytes alone give: the flags,
// the unknown fields and the rejected flags.
func TestBuilder_Build_TreeOfObject(t *testing.T) {
	t.Parallel()

	const (
		dated = "d:\n  variations: {v: 1, w: 2}\n  defaultRule: {variation: v}\n  scheduledRollout:\n" +
			"    - date: \"2030-01-01T12:00:00Z\"\n      variations: {v: 2}\n"
		unknown  = "u:\n  variations: {v: 1}\n  defaultRule: {variation: v}\n  zz: 1\n"
		rejected = "r:\n  variations: {v: 1}\n  defaultRule: {variation: nope}\n"
		merged   = "base: &b\n  variations: {v: 1}\n  defaultRule: {variation: v}\nm:\n  <<: *b\n"
	)

	tests := []struct {
		name         string
		text         string
		wantTaken    int
		wantFlags    int
		wantRejected int
		wantUnknown  int
	}{
		{name: "a plain file", text: string(flagsYAML(1, "x", "y")), wantTaken: 1, wantFlags: 2},
		{name: "a file with a date", text: dated, wantTaken: 1, wantFlags: 1},
		{name: "a file with an unknown field", text: unknown, wantTaken: 1, wantFlags: 1, wantUnknown: 1},
		{name: "a file with a rejected flag", text: rejected, wantTaken: 1, wantRejected: 1},
		{name: "a file with a merge key", text: merged, wantTaken: 1, wantFlags: 2},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			tree, err := controlplane.ParseFlagsTree([]byte(tt.text))
			require.NoError(t, err)

			plain := obj(flagruntime.KindFlags, []byte(tt.text))
			handed := plain
			handed.Tree = tree

			sets := setsObj(t, fset("a", src("f1"), keyA))

			for _, round := range []flagruntime.Object{handed, handed} {
				builder := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{})

				built, buildErr := builder.Build(t.Context(), content(1, objs{"f1": round, setsName: sets}))
				require.NoError(t, buildErr)

				status := built.Runtime.Status.Objects["f1"]
				require.NotNil(t, status)
				assert.Equal(t, tt.wantTaken, built.Stats.TreesTaken)
				assert.Equal(t, tt.wantFlags, status.Flags)
				assert.Len(t, status.Rejected, tt.wantRejected)
				assert.Equal(t, tt.wantUnknown, status.UnknownFields)
			}

			// the bytes alone: the same answer, no tree taken
			builder := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{})

			built, err := builder.Build(t.Context(), content(1, objs{"f1": plain, setsName: sets}))
			require.NoError(t, err)

			status := built.Runtime.Status.Objects["f1"]
			require.NotNil(t, status)
			assert.Zero(t, built.Stats.TreesTaken)
			assert.Equal(t, tt.wantFlags, status.Flags)
			assert.Len(t, status.Rejected, tt.wantRejected)
			assert.Equal(t, tt.wantUnknown, status.UnknownFields)
		})
	}
}
