package flagspec_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// An empty collection and an absent one are not always the same to the validator (an empty percentage is refused, an
// absent one is not): flags written as JSON and read again must validate as they did before.
func TestFlagsJSONKeepValidity(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		source  string
		invalid bool
	}{
		{name: "empty percentage next to a variation", invalid: true,
			source: "a: {variations: {v: 1}, defaultRule: {variation: v, percentage: {}}}\n"},
		{name: "empty percentage of a targeting rule", invalid: true,
			source: "a: {variations: {v: 1}, defaultRule: {variation: v}, " +
				"targeting: [{query: 'a eq 1', variation: v, percentage: {}}]}\n"},
		{name: "empty targeting list",
			source: "a: {variations: {v: 1}, defaultRule: {variation: v}, targeting: []}\n"},
		{name: "empty metadata",
			source: "a: {variations: {v: 1}, defaultRule: {variation: v}, metadata: {}}\n"},
		{name: "empty scheduled rollout",
			source: "a: {variations: {v: 1}, defaultRule: {variation: v}, scheduledRollout: []}\n"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			flags, _, err := flagspec.UnmarshalFlags([]byte(tt.source), "")
			require.NoError(t, err)
			assert.Equal(t, tt.invalid, flagspec.ValidateFlags(flags) != nil, "as read")

			text, err := jsonkit.Marshal(flags)
			require.NoError(t, err)

			back, _, err := flagspec.UnmarshalFlags(text, flagspec.FormatJSON)
			require.NoError(t, err)
			assert.Equal(t, tt.invalid, flagspec.ValidateFlags(back) != nil, "as written as JSON and read again: %s", text)
		})
	}
}
