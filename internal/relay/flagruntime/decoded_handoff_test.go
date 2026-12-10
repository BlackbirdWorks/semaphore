package flagruntime_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/flagspec/flagcheck"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
)

// The flags that the validation decoded are the ones that the build serves: the answer is the one of a build that
// decodes the tree itself, for all the flags handed, for some of them, and for none.
func TestBuilder_Build_HandedDecodedFlags(t *testing.T) {
	t.Parallel()

	text := treeFlag("a", 1, "") + treeFlag("b", 2, "") + treeFlag("c", 3, "  bogus: 1\n") +
		"d:\n  defaultRule: {variation: zz}\n"

	tests := []struct {
		name string
		// handed is the number of flags, from the first, that the validation decoded: -1 for no hand-over at all
		handed int
		// claimed says that another build took the tree first
		claimed bool
		want    int
	}{
		{name: "every flag handed", handed: 4, want: 1},
		{name: "some flags handed", handed: 2, want: 1},
		{name: "no flag handed", handed: 0, want: 1},
		{name: "no hand-over", handed: -1, want: 1},
		{name: "tree taken by another build, the bytes are read", handed: 4, claimed: true, want: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			plain, err := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{}).
				Build(context.Background(), treeContent(t, 1, "yaml", text))
			require.NoError(t, err)

			tree, err := flagspec.ParseFlagsTree([]byte(text))
			require.NoError(t, err)

			entries, ok := tree.Entries()
			require.True(t, ok)

			content := treeHandoffContent(t, 1, text, tree)

			if tt.handed >= 0 {
				decoded, decodeErr := flagcheck.DecodeTree(tree, entries[:tt.handed])
				require.NoError(t, decodeErr)

				object := content.Objects[treeFlagsName]
				object.Decoded = flagruntime.NewDecodedFlags(decoded.Flags())
				content.Objects[treeFlagsName] = object
			}

			if tt.claimed {
				require.True(t, tree.Take())
			}

			got, err := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{}).
				Build(context.Background(), content)
			require.NoError(t, err)

			assert.Equal(t, tt.want, got.Stats.TreesTaken)
			assert.Equal(t, answerOf(t, plain), answerOf(t, got))
		})
	}
}
