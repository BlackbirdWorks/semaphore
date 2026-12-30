package valkeysegment_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/valkeysegment"
)

// budgetConn records whether the deadline of each page of a scan is a budget of the relay.
type budgetConn struct {
	valkey.DedicatedClient

	budgets chan bool
}

func (c *budgetConn) DoMulti(ctx context.Context, multi ...valkey.Completed) []valkey.ValkeyResult {
	c.budgets <- segment.IsBudget(ctx)

	return c.DedicatedClient.DoMulti(ctx, multi...)
}

// TestProvider_Members_Budget pins that the time of a scan without a deadline of the caller is a budget: a store that
// does not answer in it is too slow, and counts as a store failure, not as a caller that went away.
func TestProvider_Members_Budget(t *testing.T) {
	t.Parallel()

	tests := []struct {
		within     func(ctx context.Context) (context.Context, context.CancelFunc)
		name       string
		wantBudget bool
	}{
		{name: "a caller without a deadline", within: context.WithCancel, wantBudget: true},
		{
			name: "a caller with a deadline of its own",
			within: func(ctx context.Context) (context.Context, context.CancelFunc) {
				return context.WithTimeout(ctx, time.Hour)
			},
		},
		{
			name: "a caller with the budget of the relay",
			within: func(ctx context.Context) (context.Context, context.CancelFunc) {
				return segment.WithBudget(ctx, time.Hour)
			},
			wantBudget: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := newStubServer(t)
			srv.setMembers(snapSetKey, idAlice)

			client, err := valkey.NewClient(*srv.clientOption())
			require.NoError(t, err)
			t.Cleanup(client.Close)

			recording := &fakeClient{inner: client, budgets: make(chan bool, 1)}
			prov, err := valkeysegment.New(recording, &valkeysegment.Options{
				Segments: map[string]valkeysegment.SegmentOptions{snapAlpha: {Key: snapSetKey}},
			})
			require.NoError(t, err)
			t.Cleanup(prov.Close)

			ctx, cancel := tt.within(t.Context())
			defer cancel()

			for _, scanErr := range prov.Members(ctx, snapAlpha) {
				require.NoError(t, scanErr)
			}

			assert.Equal(t, tt.wantBudget, <-recording.budgets)
		})
	}
}
