package flagruntime_test

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
)

// readFlags reads the first count entries of a text as the validation of a flag file does, and gives the tree.
func readFlags(t *testing.T, text string, count int, opts ...flagspec.ReadOption) *flagspec.FlagsTree {
	t.Helper()

	tree, err := flagspec.ParseFlagsTree([]byte(text), opts...)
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

// A flag with a scheduled step whose date is a quoted string, and one whose date is not, are checked by the validation
// before the build: the check that the build takes from the tree is the one it makes itself on the bytes.
func TestBuilder_Build_ChecksOfDatedFlags(t *testing.T) {
	t.Parallel()

	step := func(date string) string {
		return "  scheduledRollout:\n    - {date: " + date + ", variations: {v: 3}}\n  bogus: 1\n"
	}

	text := treeFlag("a", 1, step(`"2030-01-01T12:00:00Z"`)) + treeFlag("b", 2, step("2031-01-01T12:00:00Z"))

	plain, err := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{}).
		Build(context.Background(), treeContent(t, 1, "yaml", text))
	require.NoError(t, err)

	handed, err := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{}).
		Build(context.Background(), treeHandoffContent(t, 2, text, readFlags(t, text, 2)))
	require.NoError(t, err)

	assert.Equal(t, 2, handed.Stats.ChecksReused)
	assert.Equal(t, answerOf(t, plain).flags, answerOf(t, handed).flags)
	assert.Len(t, handed.Runtime.Status.Objects[treeFlagsName].UnknownFieldPaths, 2)
	assert.Equal(t,
		plain.Runtime.Status.Objects[treeFlagsName].UnknownFieldPaths,
		handed.Runtime.Status.Objects[treeFlagsName].UnknownFieldPaths,
	)
}

// A file whose flags take as many steps as the check of a file allows, less one and exactly: the build takes the step
// count of each flag from the tree, so it reports the unknown fields of the first and none of the second, as a build
// from the bytes does. The limit is a small one that the reader and the builder are given (see
// [TestStepsExceeded_Default] for the default of the limit): a file at the default takes a million nodes.
func TestBuilder_Build_StepLimitFromHandedTree(t *testing.T) {
	t.Parallel()

	// flag writes a flag with a list of n zeros more than the smallest one in its metadata: each of them is one step,
	// and a list of scalars is the cheapest way to take a step, in bytes and in what the reader builds for it.
	flag := func(name string, n int, extra string) string {
		return name + ":\n  variations: {v: 1, w: 0}\n  defaultRule: {variation: v}\n" +
			"  metadata: {m: [" + strings.TrimSuffix(strings.Repeat("0,", n), ",") + "]}\n" + extra
	}

	const limit = 3000

	read := flagspec.WithMaxSteps(limit)

	tree, parseErr := flagspec.ParseFlagsTree([]byte(flag("a", 0, "")), read)
	require.NoError(t, parseErr)

	entries, _ := tree.Entries()
	_, steps, readErr := tree.ReadEntries(entries)
	require.NoError(t, readErr)

	const (
		bound = 2 * limit
		each  = 100
	)

	base := steps[0]
	over := sort.Search(bound, func(n int) bool { return flagspec.StepsExceeded(n, read) })
	require.Equal(t, limit, over)
	require.Less(t, over, bound)

	// build gives a file of flags that take target steps, the first with an unknown field
	build := func(target int) (string, int) {
		count := (target - base) / (base + each)
		last := target - count*(base+each) - base

		var b strings.Builder

		_, _ = b.WriteString(flag("f0000", each, "  bogus: 1\n"))

		for i := 1; i < count; i++ {
			_, _ = b.WriteString(flag(fmt.Sprintf("f%04d", i), each, ""))
		}

		_, _ = b.WriteString(flag("g", last, ""))

		return b.String(), count + 1
	}

	tests := []struct {
		name    string
		target  int
		unknown int
	}{
		{name: "one step under the limit", target: over - 1, unknown: 1},
		{name: "at the limit", target: over, unknown: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			text, flags := build(tt.target)

			opts := flagruntime.BuilderOptions{MaxSteps: limit}

			plain, err := flagruntime.NewBuilder(newService(t), opts).
				Build(context.Background(), treeContent(t, 1, "yaml", text))
			require.NoError(t, err)

			handed, err := flagruntime.NewBuilder(newService(t), opts).
				Build(context.Background(), treeHandoffContent(t, 2, text, readFlags(t, text, flags, read)))
			require.NoError(t, err)

			assert.Equal(t, flags, handed.Stats.ChecksReused)
			assert.Len(t, plain.Runtime.Status.Objects[treeFlagsName].UnknownFieldPaths, tt.unknown)
			assert.Equal(t,
				plain.Runtime.Status.Objects[treeFlagsName].UnknownFieldPaths,
				handed.Runtime.Status.Objects[treeFlagsName].UnknownFieldPaths,
			)
			assert.Equal(t, answerOf(t, plain).flags, answerOf(t, handed).flags)
		})
	}
}

// A file with a name twice, or with a second document, is not read by flag: the tree remembers no check, the counter
// stays zero and the build answers as a build from the bytes does.
func TestBuilder_Build_NoChecksFromNotPlainFile(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		text string
	}{
		{name: "a name twice", text: treeFlag("a", 1, "") + treeFlag("a", 2, "")},
		{name: "a second document", text: treeFlag("a", 1, "") + "---\n" + treeFlag("b", 2, "")},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			plain, plainErr := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{}).
				Build(context.Background(), treeContent(t, 1, "yaml", tt.text))

			handed, handedErr := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{}).
				Build(context.Background(), treeHandoffContent(t, 2, tt.text, heldTreeOf(t, tt.text, true)))

			require.Equal(t, plainErr == nil, handedErr == nil)

			if plainErr != nil {
				assert.Equal(t, plainErr.Error(), handedErr.Error())

				return
			}

			assert.Zero(t, handed.Stats.ChecksReused)
			assert.Equal(t, answerOf(t, plain), answerOf(t, handed))
		})
	}
}
