package flagruntime_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
)

// treeHandoffContent is treeContent with the tree of the text on the flags object.
func treeHandoffContent(t *testing.T, gen uint64, text string, tree *flagspec.FlagsTree) *flagruntime.Content {
	t.Helper()

	built := treeContent(t, gen, "yaml", text)

	object := built.Objects[treeFlagsName]
	object.Tree = tree
	built.Objects[treeFlagsName] = object

	return built
}

// heldTreeOf reads a text into a tree and reads it as the validation of a flag file does (the strict read of every
// flag, which rewrites the times), then puts it back.
func heldTreeOf(t *testing.T, text string, check bool) *flagspec.FlagsTree {
	t.Helper()

	tree, err := flagspec.ParseFlagsTree([]byte(text))
	require.NoError(t, err)

	if entries, plain := tree.Entries(); check && plain {
		// the checks may refuse a flag: the tree is put back whatever they say
		_, _, _ = tree.ReadEntries(entries)

		tree.Restore()
	}

	return tree
}

func TestBuilder_Build_HandedTree(t *testing.T) {
	t.Parallel()

	dated := treeFlag("a", 1, "  scheduledRollout:\n    - {date: \"2030-01-01T12:00:00Z\", variations: {v: 2}}\n"+
		"    - {date: 2031-01-01T12:00:00Z, variations: {v: 3}}\n")

	tests := []struct {
		name string
		text string
		// check says that the tree was read by the validation before the hand-over.
		check bool
	}{
		{name: "a plain mapping", text: treeFlag("a", 1, "") + treeFlag("b", 2, ""), check: true},
		{name: "a plain mapping that was not read", text: treeFlag("a", 1, "") + treeFlag("b", 2, "")},
		{name: "times in two spellings", text: dated, check: true},
		{name: "an unknown field", text: treeFlag("a", 1, "  bogus: 1\n"), check: true},
		{name: "a flag that fails", text: treeFlag("a", 1, "") + "b:\n  defaultRule: {variation: zz}\n", check: true},
		{
			name:  "a merge key",
			text:  "base: &b\n  variations: {v: 1}\n  defaultRule: {variation: v}\nf:\n  <<: *b\n",
			check: true,
		},
		{name: "a second document", text: treeFlag("a", 1, "") + "---\n" + treeFlag("b", 1, ""), check: true},
		{name: "an empty file", text: ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			builder := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{})
			plain, err := builder.Build(context.Background(), treeContent(t, 1, "yaml", tt.text))
			require.NoError(t, err)

			tree := heldTreeOf(t, tt.text, tt.check)

			handed, err := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{}).
				Build(context.Background(), treeHandoffContent(t, 1, tt.text, tree))
			require.NoError(t, err)

			assert.Equal(t, 1, handed.Stats.TreesTaken)
			assert.Zero(t, plain.Stats.TreesTaken)
			assert.Equal(t, answerOf(t, plain), answerOf(t, handed), "the tree gives the answer of the bytes")

			// the tree was claimed by the build above: another build of the same content parses the bytes
			again, err := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{}).
				Build(context.Background(), treeHandoffContent(t, 1, tt.text, tree))
			require.NoError(t, err)

			assert.Zero(t, again.Stats.TreesTaken)
			assert.Equal(t, answerOf(t, plain), answerOf(t, again))
		})
	}
}

// A tree comes with a YAML flags object only: the others are read from their bytes.
func TestBuilder_Build_HandedTreeIsForYAML(t *testing.T) {
	t.Parallel()

	const text = `{"f": {"variations": {"v": 1}, "defaultRule": {"variation": "v"}}}`

	tree := heldTreeOf(t, "f:\n  variations: {v: 1}\n  defaultRule: {variation: v}\n", true)

	object := obj(flagruntime.KindFlags, []byte(text))
	object.Format = "json"
	object.Tree = tree

	built, err := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{}).Build(
		context.Background(),
		content(1, objs{
			treeFlagsName: object,
			setsName:      setsObj(t, fset(treeSetName, src(treeFlagsName), keyA)),
		}),
	)
	require.NoError(t, err)

	assert.Zero(t, built.Stats.TreesTaken)
	assert.Len(t, built.Runtime.FlagSets[treeSetName].Flags, 1)
	assert.True(t, tree.Take(), "the tree was not claimed")
}
