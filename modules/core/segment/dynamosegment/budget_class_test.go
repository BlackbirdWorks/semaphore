package dynamosegment_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamosegment"
)

// pastDeadline is the context of a caller whose deadline has passed while its Err() still reports nothing: the window
// in which the socket and the context of the caller end at one instant and the client reports the socket first.
type pastDeadline struct {
	context.Context //nolint:containedctx // it wraps a context to report a deadline that Err() does not yet

	at time.Time
}

// A deadline that the relay set ([segment.WithBudget]) is no affair of the caller: a store that does not answer within
// it is a timeout of the store (class, status, error). The deadline of a caller is the caller's. The context is the
// one end of the wait: the fake holds the call until it ends.
func TestProvider_BudgetOwner(t *testing.T) {
	t.Parallel()

	const bound = 50 * time.Millisecond

	entries := []struct {
		call func(ctx context.Context, prov *dynamosegment.Provider) error
		name string
	}{
		{name: "contains", call: func(ctx context.Context, prov *dynamosegment.Provider) error {
			return prov.Contains(ctx, []segment.Lookup{{Segment: segBeta, ID: memAlice}})
		}},
		{name: "init", call: func(ctx context.Context, prov *dynamosegment.Provider) error { return prov.Init(ctx) }},
		{name: "version", call: func(ctx context.Context, prov *dynamosegment.Provider) error {
			_, err := prov.Version(ctx, segBeta)
			if err != nil {
				return fmt.Errorf("version: %w", err)
			}

			return nil
		}},
	}

	owners := []struct {
		wrap        func(context.Context) (context.Context, context.CancelFunc)
		wantCause   error
		wantNot     error
		name        string
		wantFailure dynamosegment.Class
	}{
		{
			name: "budget of the relay", wantFailure: dynamosegment.ClassTimeout,
			wantCause: dynamosegment.ErrTimeout, wantNot: dynamosegment.ErrCallerDeadline,
			wrap: func(ctx context.Context) (context.Context, context.CancelFunc) {
				return segment.WithBudget(ctx, bound)
			},
		},
		{
			name: "deadline of the caller", wantFailure: dynamosegment.ClassNone,
			wantCause: dynamosegment.ErrCallerDeadline, wantNot: dynamosegment.ErrTimeout,
			wrap: func(ctx context.Context) (context.Context, context.CancelFunc) {
				return context.WithTimeout(ctx, bound)
			},
		},
		{
			name: "deadline of the caller below a longer budget", wantFailure: dynamosegment.ClassNone,
			wantCause: dynamosegment.ErrCallerDeadline, wantNot: dynamosegment.ErrTimeout,
			wrap: func(ctx context.Context) (context.Context, context.CancelFunc) {
				caller, stop := context.WithTimeout(ctx, bound)
				budget, cancel := segment.WithBudget(caller, time.Minute)

				return budget, func() { cancel(); stop() }
			},
		},
		{
			name: "cancel of the caller", wantFailure: dynamosegment.ClassNone,
			wantCause: context.Canceled, wantNot: dynamosegment.ErrTimeout,
			wrap: func(ctx context.Context) (context.Context, context.CancelFunc) {
				caller, cancel := context.WithCancel(ctx)
				cancel()

				return caller, cancel
			},
		},
	}

	for _, entry := range entries {
		for _, owner := range owners {
			t.Run(entry.name+"/"+owner.name, func(t *testing.T) {
				t.Parallel()

				fake := newFake()
				prov, _ := newProvider(t, fake, &dynamosegment.Options{
					Segments: map[string]dynamosegment.SegmentOptions{segBeta: {VersionKey: "ver"}},
				})

				fake.Hang()
				t.Cleanup(fake.Release)

				ctx, stop := owner.wrap(t.Context())
				defer stop()

				err := entry.call(ctx, prov)

				require.ErrorIs(t, err, owner.wantCause)
				require.NotErrorIs(t, err, owner.wantNot)
				assert.Equal(t, owner.wantFailure, prov.Status().LastFailure)
			})
		}
	}
}

func (c pastDeadline) Deadline() (time.Time, bool) { return c.at, true }

// A deadline of the caller that passed before its context says so is the caller's, whichever error the client
// reports first: a network timeout is no timeout of the store.
func TestProvider_Contains_CallerDeadlineBeforeItsContext(t *testing.T) {
	t.Parallel()

	fake := newFake()
	fake.failBatch = networkError{timeout: true}

	prov, _ := newProvider(t, fake, &dynamosegment.Options{Segments: keysOnly(segBeta)})

	//idioms:allow wallclock: matches Go runtime clock used by ctx.Deadline
	ctx := pastDeadline{Context: context.Background(), at: time.Now().Add(-time.Second)}
	err := prov.Contains(ctx, []segment.Lookup{{Segment: segBeta, ID: memAlice}})

	require.ErrorIs(t, err, dynamosegment.ErrCallerDeadline)
	require.NotErrorIs(t, err, dynamosegment.ErrTimeout)
	assert.Equal(t, dynamosegment.ClassNone, prov.Status().LastFailure, "not a fault of the store")
}

// A call whose first round brought a malformed item and unprocessed keys, and whose second round ended in a failure of
// another class, ends as the more severe class of the two by the ranking of the repo (a caller that left, then a
// timeout, then an unavailable store, before a malformed reply), in either order.
func TestProvider_Contains_MalformedThenLostRound(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wait      func(context.Context, time.Duration) error
		name      string
		wantClass dynamosegment.Class
	}{
		{
			name:      "the caller leaves",
			wait:      func(context.Context, time.Duration) error { return context.Canceled },
			wantClass: dynamosegment.ClassCanceled,
		},
		{
			name:      "the round times out",
			wait:      func(context.Context, time.Duration) error { return fmt.Errorf("wait: %w", context.DeadlineExceeded) },
			wantClass: dynamosegment.ClassTimeout,
		},
		{
			name:      "the store is unavailable",
			wait:      func(context.Context, time.Duration) error { return errBoom },
			wantClass: dynamosegment.ClassUnavailable,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fake := newFake()
			fake.extraItems = []attrs{{segOther: &types.AttributeValueMemberS{Value: "x"}}} // malformed in round one
			fake.leave = []int{1}                                                           // one key left unprocessed

			prov, _ := newProvider(t, fake, &dynamosegment.Options{Segments: keysOnly(segBeta), Wait: tt.wait})

			err := prov.Contains(t.Context(), []segment.Lookup{
				{Segment: segBeta, ID: "u000"}, {Segment: segBeta, ID: "u001"},
			})

			var lerr *dynamosegment.LookupError

			require.ErrorAs(t, err, &lerr)
			assert.Equal(t, tt.wantClass, lerr.Class)
		})
	}
}
