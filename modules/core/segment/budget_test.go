package segment_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
)

// layer is one deadline put on a context: the budget of the relay, or the deadline of a caller.
type layer struct {
	timeout time.Duration
	budget  bool
}

// A deadline is the relay's budget only when the budget set it: a deadline of the caller that is earlier keeps its
// owner, and nested budgets of the relay stay budgets.
func TestIsBudget_OwnerOfTheEffectiveDeadline(t *testing.T) {
	t.Parallel()

	const (
		short = time.Hour
		long  = 2 * time.Hour
	)

	tests := []struct {
		name   string
		layers []layer // outermost first
		want   bool
	}{
		{name: "no deadline at all", want: false},
		{name: "budget alone", layers: []layer{{short, true}}, want: true},
		{
			name:   "budget earlier than the deadline of the caller",
			layers: []layer{{long, false}, {short, true}},
			want:   true,
		},
		{
			name:   "deadline of the caller earlier than the budget",
			layers: []layer{{short, false}, {long, true}},
			want:   false,
		},
		{name: "nested budgets, inner earlier", layers: []layer{{long, true}, {short, true}}, want: true},
		{name: "nested budgets, outer earlier", layers: []layer{{short, true}, {long, true}}, want: true},
		{
			name:   "deadline of the caller below a budget, earlier",
			layers: []layer{{long, true}, {short, false}},
			want:   false,
		},
		{
			name:   "deadline of the caller below a budget, earlier than a new budget",
			layers: []layer{{long, true}, {short, false}, {long, true}}, want: false,
		},
	}

	for i := range tests {
		tt := &tests[i]

		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, segment.IsBudget(layered(t, tt.layers)))
		})
	}
}

// layered puts the layers on a context, the first one outermost.
func layered(t *testing.T, layers []layer) context.Context {
	t.Helper()

	if len(layers) == 0 {
		return context.Background()
	}

	parent := layered(t, layers[:len(layers)-1])
	last := layers[len(layers)-1]

	var (
		ctx    context.Context
		cancel context.CancelFunc
	)

	if last.budget {
		ctx, cancel = segment.WithBudget(parent, last.timeout)
	} else {
		ctx, cancel = context.WithTimeout(parent, last.timeout)
	}

	t.Cleanup(cancel)

	return ctx
}
