package flagruntime_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
)

func TestEvaluator_ConfigTag_CanonicalKeys(t *testing.T) {
	t.Parallel()

	svc := flagdef.NewService()
	t.Cleanup(svc.Close)

	eval := flagruntime.NewEvaluator(svc, nil)
	set := &flagruntime.FlagSet{
		Name: "s",
		Flags: map[string]*flagdef.InternalFlag{
			"a": flagWithMetadata(map[string]any{"v": 1}),
			"b": flagWithMetadata(map[string]any{"v": 2}),
		},
	}

	want, ok := eval.ConfigTag(set, []string{"a", "b"})
	require.True(t, ok)

	tests := []struct {
		name      string
		keys      []string
		wantMatch bool
	}{
		{name: "reversed order", keys: []string{"b", "a"}, wantMatch: true},
		{name: "duplicate leading key", keys: []string{"a", "a", "b"}, wantMatch: true},
		{name: "unsorted with duplicate", keys: []string{"b", "a", "b"}, wantMatch: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, gotOK := eval.ConfigTag(set, tt.keys)
			require.True(t, gotOK)
			assert.Equal(t, tt.wantMatch, got == want)
		})
	}
}
