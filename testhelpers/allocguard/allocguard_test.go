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
			name: "just above 10% fails", budget: 43, measured: 48,
			want: []string{
				"OFREP single", "budget 43", "measured 48", "ROSE by 5", "-memprofile", "TestGuard_AllocationsBudget",
				"docs/dev/performance.md#allocation-guard",
			},
		},
		{
			name: "one above a small budget passes", budget: 7, measured: 8,
		},
		{
			name: "two above a small budget fails", budget: 7, measured: 9,
			want: []string{"budget 7", "measured 9", "ROSE by 2"},
		},
		{name: "10% above passes", budget: 100, measured: 110},
		{
			name: "above 10% fails", budget: 100, measured: 111,
			want: []string{"budget 100", "measured 111", "ROSE by 11"},
		},
		{name: "equal passes", budget: 43, measured: 43},
		{name: "below passes", budget: 43, measured: 41},
		{name: "far below passes", budget: 43, measured: 20},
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
		})
	}
}

func TestHint(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		want     []string
		budget   float64
		measured float64
	}{
		{name: "equal", budget: 43, measured: 43},
		{name: "above", budget: 43, measured: 44},
		{name: "a little below", budget: 43, measured: 40},
		{name: "one below a small budget", budget: 7, measured: 6},
		{
			name: "far below", budget: 100, measured: 80,
			want: []string{
				"OFREP single", "budget 100", "measured 80", "Lower the budget to 80",
				"docs/dev/performance.md#allocation-guard",
			},
		},
		{name: "two below a small budget", budget: 7, measured: 5, want: []string{"Lower the budget to 5"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := allocguard.Hint("OFREP single", tt.budget, tt.measured)
			if tt.want == nil {
				assert.Empty(t, got)

				return
			}

			for _, part := range tt.want {
				assert.Contains(t, got, part)
			}
		})
	}
}
