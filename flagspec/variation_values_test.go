package flagspec_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
)

// TestValidateVariationValues: the check of the value types is the one ValidateFlags makes, and it reports no other
// problem of the flag.
func TestValidateVariationValues(t *testing.T) {
	t.Parallel()

	const (
		wantNone    = ""
		unsupported = "flagspec: invalid document: f.variations.a: must have a value of a supported type, not null"
	)

	tests := []struct {
		name     string
		text     string
		wantText string
	}{
		{name: "int64 max", text: "f:\n  variations: {a: 9223372036854775807}\n", wantText: wantNone},
		{name: "uint64 max", text: "f:\n  variations: {a: 18446744073709551615}\n", wantText: unsupported},
		{name: "above int64", text: "f:\n  variations: {a: 9223372036854775808}\n", wantText: unsupported},
		{name: "a float", text: "f:\n  variations: {a: 1.8446744073709552e19}\n", wantText: wantNone},
		{name: "no default rule is not reported", text: "f:\n  variations: {a: 1, b: x}\n", wantText: wantNone},
		{
			name:     "in a scheduled step",
			text:     "f:\n  variations: {a: 1}\n  scheduledRollout:\n    - variations: {a: 18446744073709551615}\n",
			wantText: "flagspec: invalid document: f.scheduledRollout[0].variations.a: " +
				"must have a value of a supported type, not null",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			flags, _, err := flagspec.UnmarshalFlags([]byte(tt.text), flagspec.FormatYAML)
			require.NoError(t, err)

			err = flagspec.ValidateVariationValues(flags)
			if tt.wantText == wantNone {
				assert.NoError(t, err)

				return
			}

			require.Error(t, err)
			assert.Equal(t, tt.wantText, err.Error())
		})
	}
}
