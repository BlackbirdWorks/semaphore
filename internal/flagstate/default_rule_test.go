package flagstate_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/internal/flagstate"
)

const ownKey = "labels"

// WithDefaultRule adds the key to a copy: the map of an answer can be shared by every answer of its flag.
func TestWithDefaultRule(t *testing.T) {
	t.Parallel()

	shared := map[string]any{ownKey: "v"}

	tests := []struct {
		metadata map[string]any
		want     map[string]any
		name     string
	}{
		{
			name: "no metadata", metadata: nil,
			want: map[string]any{flagstate.MetadataDefaultRule: true},
		},
		{
			name: "metadata of the flag is kept", metadata: shared,
			want: map[string]any{ownKey: "v", flagstate.MetadataDefaultRule: true},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, flagstate.WithDefaultRule(tt.metadata))
		})
	}

	assert.Equal(t, map[string]any{ownKey: "v"}, shared, "the shared map is not changed")
}
