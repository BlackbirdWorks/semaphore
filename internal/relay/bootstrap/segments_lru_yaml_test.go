package bootstrap_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
)

// SegmentsLRU decodes by itself too (a Go caller of the type): the shapes it refuses.
func TestSegmentsLRU_UnmarshalYAML(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		doc     string
		wantErr bool
		wantOff bool
	}{
		{name: "the switch", doc: "\"off\"", wantOff: true},
		{name: "a mapping", doc: "{shards: 4}"},
		{name: "a list", doc: "[1, 2]", wantErr: true},
		{name: "a setting of the wrong kind", doc: "{shards: many}", wantErr: true},
		{name: "a number", doc: "3", wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var lru bootstrap.SegmentsLRU

			err := yaml.Unmarshal([]byte(tt.doc), &lru)
			if tt.wantErr {
				require.Error(t, err)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.wantOff, lru.Off)
		})
	}
}
