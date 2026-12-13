package flagdata_test

import (
	"sort"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
)

// A flag file whose checks take more steps than the check of a whole file allows is refused with the reason of the
// whole file check, and one step less is accepted: the validation of a file by its flags does not decide a file that
// near the limit, the readers of the whole file do. The file is one flag with a metadata list of scalar zeros, each of
// them one step, which is the cheapest way to take a step.
func TestConsumer_StepLimitOfTheWholeFile(t *testing.T) {
	t.Parallel()

	flag := func(n int) string {
		return "a:\n  variations: {v: 1, w: 0}\n  defaultRule: {variation: v}\n" +
			"  metadata: {m: [" + strings.TrimSuffix(strings.Repeat("0,", n), ",") + "]}\n"
	}

	tree, err := flagspec.ParseFlagsTree([]byte(flag(0)))
	require.NoError(t, err)

	entries, _ := tree.Entries()
	_, steps, err := tree.ReadEntries(entries)
	require.NoError(t, err)

	const bound = 2_000_000

	over := sort.Search(bound, func(n int) bool { return flagspec.StepsExceeded(n) })
	require.Less(t, over, bound)

	// the flag takes its own steps and each zero one; the file check allows this many zeros, and not one more
	longest := over - 1 - steps[0]

	tests := []struct {
		name   string
		reason string
		zeros  int
	}{
		{name: "at the limit", zeros: longest},
		{
			name: "one step over the limit", zeros: longest + 1,
			reason: "flags src/flags/a.yaml: the object is not a valid document: decode error",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newRig(t)
			rig.feed(setEvent(setOne, setNoName, map[string]string{fileA: flag(tt.zeros)}), pass(setOne))

			refused := statusOf(rig.cons).Invalid
			if tt.reason == "" {
				assert.Empty(t, refused)

				return
			}

			require.Len(t, refused, 1)
			assert.Equal(t, tt.reason, refused[0].Reason)
		})
	}
}
