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

func TestInternalFlag_ServedRefused(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		wantReason string
		kind       flagdef.SegmentKind
	}{
		{
			name: "a static set or an undefined name",
			kind: flagdef.SegmentKindGeneric,
			wantReason: "the flag uses segments, which an in-process provider cannot evaluate; " +
				"evaluate it on the relay",
		},
		{
			name: "a snapshot segment", kind: flagdef.SegmentKindSnapshot,
			wantReason: "the flag uses a snapshot segment, which an in-process provider cannot evaluate; " +
				"evaluate it on the relay",
		},
		{
			name: "a lookup segment", kind: flagdef.SegmentKindLookup,
			wantReason: "the flag uses a lookup segment: lookup segments need remote evaluation, an in-process " +
				"provider cannot ask the store; evaluate it on the relay",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rules := []flagdef.Rule{{}}
			flag := &flagdef.InternalFlag{Rules: &rules}

			got := flag.ServedRefused(tt.kind)

			assert.Equal(t, tt.wantReason, tt.kind.Refusal())
			assert.Equal(t, tt.wantReason, (*got.Metadata)[flagdef.MetadataInProcessRefused])
			assert.True(t, got.IsDisable())
			assert.Nil(t, got.Rules)
			assert.True(t, *got.TrackEvents, "the default tracking is applied")
		})
	}
}
