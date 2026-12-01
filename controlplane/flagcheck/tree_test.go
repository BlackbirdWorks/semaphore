package flagcheck_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/controlplane"
	"github.com/blackbirdworks/semaphore/controlplane/flagcheck"
)

// DecodeTree and Check of the result give the answer of Check on the text: the same flags pass, the same flags are
// refused, with the same message.
func TestDecodeTree_AgreesWithCheck(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		text string
	}{
		{name: "one good flag", text: "a: {variations: {v: 1}, defaultRule: {variation: v}}\n"},
		{
			name: "a query that does not parse",
			text: "a: {variations: {v: 1}, defaultRule: {variation: v}, targeting: [{query: 'a ===', variation: v}]}\n",
		},
		{
			name: "two flags, one refused",
			text: "a: {variations: {v: 1}, defaultRule: {variation: v}}\nb: {variations: {v: 1}, defaultRule: {variation: w}}\n",
		},
		{
			name: "a percentage that is too large",
			text: "a: {variations: {v: 1, w: 2}, defaultRule: {percentage: {v: 80, w: 50}}}\n",
		},
		{name: "an unknown field", text: "a: {variations: {v: 1}, defaultRule: {variation: v}, note: x}\n"},
		{name: "a flag that is not a mapping", text: "a: 5\n"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			want := flagcheck.Check([]byte(tt.text), "yaml")

			tree, err := controlplane.ParseFlagsTree([]byte(tt.text))
			require.NoError(t, err)

			entries, plain := tree.Entries()
			require.True(t, plain)

			decoded, err := flagcheck.DecodeTree(tree, entries)
			if err != nil {
				require.Error(t, want, "the decode of the tree refuses what Check accepts")
				assert.ErrorIs(t, err, flagcheck.ErrInvalid)

				return
			}

			got := decoded.Check()

			if want == nil {
				assert.NoError(t, got)

				return
			}

			require.Error(t, got)
			assert.Equal(t, want.Error(), got.Error())
		})
	}
}
