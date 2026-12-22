package exporter_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/exporter"
)

func TestEventSize_NestedAndCyclic(t *testing.T) {
	t.Parallel()

	cyclic := map[string]any{}
	cur := cyclic

	for range 12 {
		next := map[string]any{}
		cur["next"] = next
		cur = next
	}

	cur["self"] = cyclic

	const nestedKey = "nested"

	tests := []struct {
		event    *exporter.FeatureEvent
		name     string
		wantSize int
		wantMin  int
	}{
		{
			name: "shallow map and slice",
			event: &exporter.FeatureEvent{
				Kind: kindFeature, ContextKind: "", UserKey: "", CreationDate: 0,
				Key: benchFlagKey, Variation: "", Default: false, Version: "", Source: sourceServer, Metadata: nil,
				Value: map[string]any{"items": []any{"a", "b", "c"}, nestedKey: map[string]any{"k": "v"}},
			},
			wantSize: 128 + len(kindFeature) + len(benchFlagKey) + len(sourceServer) +
				(16 + len("items") + 3*(16+1)) + (16 + len(nestedKey) + (16 + len("k") + 1)),
		},
		{
			name: "deep cyclic map stays bounded",
			event: &exporter.FeatureEvent{
				Kind: "", ContextKind: "", UserKey: "", CreationDate: 0, Key: "", Variation: "",
				Value: cyclic, Default: false, Version: "", Source: "", Metadata: nil,
			},
			wantMin: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := exporter.EventSize(tt.event)
			if tt.wantSize > 0 {
				assert.Equal(t, tt.wantSize, got)

				return
			}

			assert.GreaterOrEqual(t, got, tt.wantMin)
		})
	}
}

func BenchmarkEventSize_Shallow(b *testing.B) {
	event := &exporter.FeatureEvent{
		Kind: kindFeature, ContextKind: "", UserKey: "", CreationDate: 0,
		Key: benchFlagKey, Variation: "", Default: false, Version: "", Source: sourceServer, Metadata: nil,
		Value: map[string]any{"items": []any{"a", "b", "c"}, "nested": map[string]any{"k": "v"}},
	}

	b.ReportAllocs()
	b.ResetTimer()

	for b.Loop() {
		_ = exporter.EventSize(event)
	}
}
