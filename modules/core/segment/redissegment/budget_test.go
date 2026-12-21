package redissegment_test

import (
	"context"
	"fmt"
	"runtime"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/redissegment"
	"github.com/blackbirdworks/semaphore/testhelpers"
)

// pastDeadline is the context of a caller whose deadline has passed while its Err() still reports nothing: the window
// in which the socket and the context of the caller end at one instant and the client reports the socket first.
type pastDeadline struct {
	context.Context //nolint:containedctx // it wraps a context to report a deadline that Err() does not yet

	at time.Time
}

// A deadline that the relay set ([segment.WithBudget]) is no affair of the caller: a store that does not answer within
// it is a timeout of the store (class, status, error). The deadline of a caller is the caller's. The context is the
// one end of the wait: the store holds the call until it ends.
func TestProvider_Contains_BudgetOwner(t *testing.T) {
	t.Parallel()

	const bound = 50 * time.Millisecond

	owners := []struct {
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
		{
			name:        "cancel of the caller",
			wantFailure: redissegment.ClassNone,
			wantCause:   redissegment.ErrCanceled,
			wantNot:     redissegment.ErrTimeout,
			wrap: func(ctx context.Context) (context.Context, context.CancelFunc) {
				caller, cancel := context.WithCancel(ctx)
				cancel()

				return caller, cancel
			},
		},
	}

	entries := []struct {
		call func(ctx context.Context, prov *redissegment.Provider) error
		name string
		// plain: the error of a snapshot call carries the error of the client, no sentinel; only the health tells
		plain bool
	}{
		{name: "contains", call: func(ctx context.Context, prov *redissegment.Provider) error {
			return prov.Contains(ctx, []segment.Lookup{lk(segBeta, idAlice)})
		}},
		{name: "version", plain: true, call: func(ctx context.Context, prov *redissegment.Provider) error {
			_, err := prov.Version(ctx, segBeta)
			if err != nil {
				return fmt.Errorf("version: %w", err)
			}

			return nil
		}},
	}

	for _, entry := range entries {
		for _, owner := range owners {
			t.Run(entry.name+"/"+owner.name, func(t *testing.T) {
				t.Parallel()

				store := &fakeStore{sets: map[string]map[string]bool{keyBeta: {idAlice: true}}}
				backend := newFaultBackend(store)
				prov := newProvider(t, store, &redissegment.Options{
					Deployment: redissegment.DeploymentStandalone,
					MissingKey: redissegment.MissingUnknown, Timeout: time.Minute,
					Segments:   map[string]redissegment.SegmentOptions{segBeta: {VersionKey: keyBeta + ":version"}},
					Primaries:  nil,
					Sockets:    nil,
					Observer:   nil,
					Atomic:     nil,
					KeyPrefix:  "",
					MaxIDBytes: 0,
					Script:     false,
				})

				backend.Hang()
				t.Cleanup(backend.Release)

				ctx, stop := owner.wrap(t.Context())
				defer stop()

				err := entry.call(ctx, prov)

				require.Error(t, err)

				if !entry.plain {
					require.ErrorIs(t, err, owner.wantCause)
					require.NotErrorIs(t, err, owner.wantNot)
				}

				assert.Equal(t, owner.wantFailure, prov.Status().LastFailure)
			})
		}
	}
}

func (c pastDeadline) Deadline() (time.Time, bool) { return c.at, true }

// A deadline of the caller that passed before its context says so is the caller's, whichever error the client
// reports first: a network timeout of the socket is no timeout of the store.
func TestProvider_Contains_CallerDeadlineBeforeItsContext(t *testing.T) {
	t.Parallel()

	store := &fakeStore{
		sets: map[string]map[string]bool{keyBeta: {idAlice: true}},
		exec: func(context.Context) error { return timeoutError{} },
	}
	prov := newProvider(t, store, &redissegment.Options{
		Deployment: redissegment.DeploymentStandalone,
		MissingKey: redissegment.MissingUnknown, Segments: twoSegments(), Timeout: time.Minute,
		Primaries:  nil,
		Sockets:    nil,
		Observer:   nil,
		Atomic:     nil,
		KeyPrefix:  "",
		MaxIDBytes: 0,
		Script:     false,
	})

	ctx := pastDeadline{Context: context.Background(), at: time.Now().Add(-time.Second)}
	err := prov.Contains(ctx, []segment.Lookup{lk(segBeta, idAlice)})

	require.ErrorIs(t, err, redissegment.ErrCallerDeadline)
	require.NotErrorIs(t, err, redissegment.ErrTimeout)
	assert.Equal(t, redissegment.ClassNone, prov.Status().LastFailure, "not a fault of the store")
}

// A transport error that reaches a snapshot call while the provider shuts down is the end of the call, not a failure
// of the store: the class is the closed one (Canceled), never Unavailable.
func TestProvider_Version_ShutdownDuringTheCall(t *testing.T) {
	t.Parallel()

	var prov *redissegment.Provider

	store := &fakeStore{values: map[string]string{}}
	store.exec = func(ctx context.Context) error {
		go func() { testhelpers.LogError(t, prov.Shutdown(ctx)) }()

		for !prov.Status().Closed {
			runtime.Gosched()
		}

		return errDial
	}

	prov = newProvider(t, store, &redissegment.Options{
		Deployment: redissegment.DeploymentStandalone,
		MissingKey: redissegment.MissingUnknown, Timeout: time.Minute,
		Segments:   map[string]redissegment.SegmentOptions{segBeta: {VersionKey: keyBeta + ":version"}},
		Primaries:  nil,
		Sockets:    nil,
		Observer:   nil,
		Atomic:     nil,
		KeyPrefix:  "",
		MaxIDBytes: 0,
		Script:     false,
	})

	_, err := prov.Version(t.Context(), segBeta)

	require.Error(t, err)
	assert.Equal(t, redissegment.ClassNone, prov.Status().LastFailure, "the shutdown ended the call: no store fault")
}
