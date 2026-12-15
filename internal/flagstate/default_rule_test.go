package flagstate_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/internal/flagstate"
)

// WithDefaultRule adds the key to a copy: the map of an answer can be shared by every answer of its flag.
func TestWithDefaultRule(t *testing.T) {
	t.Parallel()

	shared := map[string]any{"labels": "zeta"}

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
			want: map[string]any{"labels": "zeta", flagstate.MetadataDefaultRule: true},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, flagstate.WithDefaultRule(tt.metadata))
		})
	}

	assert.Equal(t, map[string]any{"labels": "zeta"}, shared, "the shared map is not changed")
}
