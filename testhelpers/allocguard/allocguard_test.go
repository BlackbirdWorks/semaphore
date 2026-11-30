package allocguard_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/testhelpers/allocguard"
)

func TestMessage(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		want     []string
		budget   float64
		measured float64
	}{
		{
			name: "rose", budget: 43, measured: 44,
			want: []string{
				"OFREP single", "budget 43", "measured 44", "ROSE by 1", "-memprofile", "TestGuard_AllocationsBudget",
				"docs/dev/performance.md#allocation-guard",
			},
		},
		{
			name: "fell", budget: 43, measured: 41,
			want: []string{
				"OFREP single", "budget 43", "measured 41", "FELL by 2", "Lower the budget to 41",
				"docs/dev/performance.md#allocation-guard",
			},
		},
		{name: "equal", budget: 43, measured: 43},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := allocguard.Message("OFREP single", "TestGuard_AllocationsBudget", tt.budget, tt.measured)
			if tt.want == nil {
				assert.Empty(t, got)

				return
			}

			for _, part := range tt.want {
				assert.Contains(t, got, part)
			}

			assert.NotContains(t, got, map[bool]string{true: "FELL", false: "ROSE"}[tt.measured > tt.budget])
		})
	}
}
