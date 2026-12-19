package flagdef_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
)

func TestInternalFlag_RefusedInProcess(t *testing.T) {
	t.Parallel()

	tests := []struct {
		metadata     *map[string]any
		wantMetadata map[string]any
		name         string
	}{
		{
			name:         "no metadata",
			wantMetadata: map[string]any{flagdef.MetadataInProcessRefused: "why"},
		},
		{
			name:     "own metadata is kept",
			metadata: &map[string]any{ownerKey: teamPlan},
			wantMetadata: map[string]any{
				ownerKey: teamPlan, flagdef.MetadataInProcessRefused: "why",
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rules := []flagdef.Rule{{}}
			flag := &flagdef.InternalFlag{Rules: &rules, Metadata: tt.metadata}

			got := flag.RefusedInProcess("why")

			assert.True(t, got.IsDisable())
			assert.Nil(t, got.Rules)
			assert.Equal(t, tt.wantMetadata, *got.Metadata)
			assert.False(t, flag.IsDisable(), "the flag it is called on is not changed")
			assert.NotNil(t, flag.Rules)
		})
	}
}

func TestSegmentRefusal(t *testing.T) {
	t.Parallel()

	assert.Equal(t,
		"the flag uses segments (a, b) and needs remote evaluation",
		flagdef.SegmentRefusal([]string{"a", "b"}),
	)
}
