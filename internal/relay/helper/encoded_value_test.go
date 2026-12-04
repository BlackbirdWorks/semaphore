package helper_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/flagstate"
	"github.com/blackbirdworks/semaphore/internal/relay/helper"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
)

// encoder stores the encodings of the variations it is given, by "flag/variation".
type encoder map[string]flagstate.EncodedValue

func (e encoder) EncodedValue(flagKey, variation string) flagstate.EncodedValue {
	return e[flagKey+"/"+variation]
}

func TestEncodedOr(t *testing.T) {
	t.Parallel()

	stored, err := flagstate.EncodeValue(map[string]any{"a": 1})
	require.NoError(t, err)

	object := map[string]any{"a": 1}
	enc := encoder{"flag/on": stored}

	tests := []struct {
		enc       service.ValueEncoder
		value     any
		want      any
		name      string
		variation string
		reason    flagdef.ResolutionReason
	}{
		{
			name:      "object with a stored encoding",
			enc:       enc,
			variation: "on",
			reason:    flagdef.ReasonStatic,
			value:     object,
			want:      stored,
		},
		{
			name:      "array with a stored encoding",
			enc:       enc,
			variation: "on",
			reason:    flagdef.ReasonTargetingMatch,
			value:     []any{1},
			want:      stored,
		},
		{
			name:      "object with none stored",
			enc:       enc,
			variation: "off",
			reason:    flagdef.ReasonStatic,
			value:     object,
			want:      object,
		},
		{name: "scalar", enc: enc, variation: "on", reason: flagdef.ReasonStatic, value: "text", want: "text"},
		{name: "nil value", enc: enc, variation: "on", reason: flagdef.ReasonStatic, value: nil, want: nil},
		{
			name:      "error keeps the default of the caller",
			enc:       enc,
			variation: "on",
			reason:    flagdef.ReasonError,
			value:     object,
			want:      object,
		},
		{
			name:      "disabled keeps the default of the caller",
			enc:       enc,
			variation: "on",
			reason:    flagdef.ReasonDisabled,
			value:     object,
			want:      object,
		},
		{
			name:      "flag set that stores nothing",
			enc:       nil,
			variation: "on",
			reason:    flagdef.ReasonStatic,
			value:     object,
			want:      object,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := helper.EncodedOr(tt.enc, "flag", tt.variation, tt.reason, tt.value)

			assert.Equal(t, tt.want, got)
		})
	}
}
