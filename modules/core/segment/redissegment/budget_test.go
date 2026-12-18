package redissegment_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/redissegment"
)

// A deadline that the relay set ([segment.WithBudget]) is no affair of the caller: a store that does not answer within
// it is a timeout of the store (class, status, error). The deadline of a caller is the caller's. The context is the
// one end of the wait: the store holds the call until it ends.
func TestProvider_Contains_BudgetOwner(t *testing.T) {
	t.Parallel()

	const bound = 50 * time.Millisecond

	tests := []struct {
		wrap        func(context.Context) (context.Context, context.CancelFunc)
		wantCause   error
		wantNot     error
		name        string
		wantFailure redissegment.Class
	}{
		{
			name:        "budget of the relay",
			wantFailure: redissegment.ClassTimeout,
			wantCause:   redissegment.ErrTimeout,
			wantNot:     redissegment.ErrCallerDeadline,
			wrap: func(ctx context.Context) (context.Context, context.CancelFunc) {
				return segment.WithBudget(ctx, bound)
			},
		},
		{
			name:        "deadline of the caller",
			wantFailure: redissegment.ClassNone,
			wantCause:   redissegment.ErrCallerDeadline,
			wantNot:     redissegment.ErrTimeout,
			wrap: func(ctx context.Context) (context.Context, context.CancelFunc) {
				return context.WithTimeout(ctx, bound)
			},
		},
		{
			name:        "deadline of the caller below a longer budget",
			wantFailure: redissegment.ClassNone,
			wantCause:   redissegment.ErrCallerDeadline,
			wantNot:     redissegment.ErrTimeout,
			wrap: func(ctx context.Context) (context.Context, context.CancelFunc) {
				caller, stop := context.WithTimeout(ctx, bound)
				budget, cancel := segment.WithBudget(caller, time.Minute)

				return budget, func() { cancel(); stop() }
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := &fakeStore{sets: map[string]map[string]bool{keyBeta: {idAlice: true}}}
			backend := newFaultBackend(store)
			prov := newProvider(t, store, &redissegment.Options{
				MissingKey: redissegment.MissingUnknown, Segments: twoSegments(), Timeout: time.Minute,
			})

			backend.Hang()
			t.Cleanup(backend.Release)

			ctx, stop := tt.wrap(t.Context())
			defer stop()

			err := prov.Contains(ctx, []segment.Lookup{lk(segBeta, idAlice)})

			require.ErrorIs(t, err, tt.wantCause)
			require.NotErrorIs(t, err, tt.wantNot)
			assert.Equal(t, tt.wantFailure, prov.Status().LastFailure)
		})
	}
}
