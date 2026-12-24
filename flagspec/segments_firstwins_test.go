package flagspec_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
)

func TestValidateSegmentsFirstWins(t *testing.T) {
	t.Parallel()

	static := func(name string, members ...string) flagspec.SegmentDefinition {
		return flagspec.SegmentDefinition{Name: name, Members: members}
	}

	tests := []struct {
		name         string
		definitions  []flagspec.SegmentDefinition
		want         []flagspec.SegmentDefinition
		wantRepeated []string
		wantErr      bool
	}{
		{
			name:        "no name twice",
			definitions: []flagspec.SegmentDefinition{static("a", "x"), static("b", "y")},
			want:        []flagspec.SegmentDefinition{static("a", "x"), static("b", "y")},
		},
		{
			name: "the first definition stands",
			definitions: []flagspec.SegmentDefinition{
				static("b", "1"), static("a", "2"), static("b", "3"), static("a", "4"), static("b", "5"),
			},
			want:         []flagspec.SegmentDefinition{static("b", "1"), static("a", "2")},
			wantRepeated: []string{"a", "b"},
		},
		{
			name:        "a later definition with another problem refuses the document",
			definitions: []flagspec.SegmentDefinition{static("a", "x"), {Name: "a"}},
			wantErr:     true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, repeated, err := flagspec.ValidateSegmentsFirstWins(
				&flagspec.SegmentsDocument{Segments: tt.definitions})
			if tt.wantErr {
				require.ErrorContains(t, err, "needs a connection")

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.want, got.Segments)
			assert.Equal(t, tt.wantRepeated, repeated)
		})
	}
}
