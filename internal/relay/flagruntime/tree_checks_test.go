package flagruntime_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
)

// readFlags reads the first count entries of a text as the validation of a flag file does, and gives the tree.
func readFlags(t *testing.T, text string, count int) *flagspec.FlagsTree {
	t.Helper()

	tree, err := flagspec.ParseFlagsTree([]byte(text))
	require.NoError(t, err)

	entries, plain := tree.Entries()
	require.True(t, plain)

	_, _, err = tree.ReadEntries(entries[:count])
	require.NoError(t, err)

	return tree
}

// A build takes the format check of a flag from the tree that the validation read it in, and checks the other flags
// itself: the counter says how many it took, and the answer (the flags, the status, the unknown fields) is the one of a
// build that read the bytes.
func TestBuilder_Build_ChecksFromHandedTree(t *testing.T) {
	t.Parallel()

	text := treeFlag("a", 1, "") + treeFlag("b", 2, "  bogus: 1\n") + treeFlag("c", 3, "  extra: {nested: 1}\n")

	tests := []struct {
		name string
		read int
	}{
		{name: "every flag was read", read: 3},
		{name: "one flag was read", read: 1},
		{name: "no flag was read", read: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			plain, err := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{}).
				Build(context.Background(), treeContent(t, 1, "yaml", text))
			require.NoError(t, err)

			handed, err := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{}).
				Build(context.Background(), treeHandoffContent(t, 2, text, readFlags(t, text, tt.read)))
			require.NoError(t, err)

			assert.Zero(t, plain.Stats.ChecksReused)
			assert.Equal(t, tt.read, handed.Stats.ChecksReused)
			assert.Equal(t, answerOf(t, plain).flags, answerOf(t, handed).flags)
			assert.Equal(t,
				plain.Runtime.Status.Objects[treeFlagsName].UnknownFieldPaths,
				handed.Runtime.Status.Objects[treeFlagsName].UnknownFieldPaths,
			)
			assert.Len(t, handed.Runtime.Status.Objects[treeFlagsName].UnknownFieldPaths, 2)
		})
	}
}

// A flag file whose read by the validation failed gives no check to the build: the tree remembers a check only for a
// file that passed, and the build checks every flag itself.
func TestBuilder_Build_NoChecksFromRefusedRead(t *testing.T) {
	t.Parallel()

	text := treeFlag("a", 1, "") + "b:\n  defaultRule: {variation: zz}\n"

	handed, err := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{}).
		Build(context.Background(), treeHandoffContent(t, 1, text, heldTreeOf(t, text, true)))
	require.NoError(t, err)

	plain, err := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{}).
		Build(context.Background(), treeContent(t, 1, "yaml", text))
	require.NoError(t, err)

	assert.Zero(t, handed.Stats.ChecksReused)
	assert.Equal(t, answerOf(t, plain), answerOf(t, handed))
}
