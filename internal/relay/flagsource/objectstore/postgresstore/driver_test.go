package postgresstore_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/postgresstore"
	"github.com/blackbirdworks/semaphore/testhelpers/pgfake"
)

// The rules of how the store drives the PostgreSQL client, seen from what reaches the server.

func TestPostgresStore_Get_NoRetryByTheDriver(t *testing.T) {
	t.Parallel()

	srv, store := fakeStore(t, nil)
	srv.Set("", table, goffRows()...)
	srv.Inject(pgfake.FaultShutdown)

	_, err := read(t.Context(), store, keyFlags, "")
	require.Error(t, err)
	assert.Len(t, srv.Probes(), 1, "the statement of the catalog is not retried: the reader owns the retries")
	assert.Empty(t, srv.Statements(), "the read is not sent after a failed probe")
}

func TestPostgresStore_Get_OneStatementForOneRead(t *testing.T) {
	t.Parallel()

	srv, store := fakeStore(t, nil)
	srv.Set("", table, goffRows()...)

	_, err := read(t.Context(), store, keyFlags, "")
	require.NoError(t, err)
	assert.Equal(t, []string{guarded(`"flag_name"`, `"config"`, `"flags"`, "")}, srv.Statements(),
		"one statement, so one snapshot, and no prepared statement for a pooler to lose")
	assert.Len(t, srv.Probes(), 1, "the catalog is asked once")
}

func TestPostgresStore_Get_PoolIsBounded(t *testing.T) {
	t.Parallel()

	const readers = 24

	srv, store := fakeStore(t, nil)
	srv.Set("", table, goffRows()...)

	var group sync.WaitGroup

	for range readers {
		group.Go(func() {
			_, err := read(t.Context(), store, keyFlags, "")
			assert.NoError(t, err)
		})
	}

	group.Wait()

	assert.Len(t, srv.Statements(), readers)
	assert.LessOrEqual(t, srv.Connections(), 4, "the pool opens at most four connections")
}

func TestPostgresStore_Get_EndedContext(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantCause error
		end       func(context.Context) (context.Context, context.CancelFunc)
		name      string
	}{
		{
			name: "a deadline that has passed", wantCause: context.DeadlineExceeded,
			end: func(ctx context.Context) (context.Context, context.CancelFunc) {
				return context.WithDeadline(ctx, time.Unix(0, 0))
			},
		},
		{
			name: "a cancelled context", wantCause: context.Canceled,
			end: func(ctx context.Context) (context.Context, context.CancelFunc) {
				ctx, cancel := context.WithCancel(ctx)
				cancel()

				return ctx, cancel
			},
		},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			srv, store := fakeStore(t, nil)
			srv.Set("", table, goffRows()...)

			ctx, cancel := tcase.end(t.Context())
			defer cancel()

			_, err := read(ctx, store, keyFlags, "")
			require.ErrorIs(t, err, tcase.wantCause)
			assert.NotErrorIs(t, err, postgresstore.ErrUnavailable)
		})
	}
}

func TestPostgresStore_Get_TimeoutOfTheRequest(t *testing.T) {
	t.Parallel()

	srv, store := fakeStore(t, func(cfg *postgresstore.Config) { cfg.RequestTimeout = 200 * time.Millisecond })
	srv.Set("", table, goffRows()...)
	srv.Hold(func(ctx context.Context) error {
		<-ctx.Done()

		return ctx.Err()
	})

	ctx := t.Context()

	_, err := read(ctx, store, keyFlags, "")
	require.NoError(t, ctx.Err())
	require.ErrorIs(t, err, context.DeadlineExceeded)

	fetch, ok := errors.AsType[*objectstore.FetchError](err)
	require.True(t, ok)
	assert.Equal(t, objectstore.ReasonError, fetch.Reason)
	assert.True(t, fetch.Retryable)
}

func TestPostgresStore_Get_TimerOfTheDriver(t *testing.T) {
	t.Parallel()

	srv := pgfake.New(t)
	srv.Set("", table, goffRows()...)
	srv.HoldStartup(func(ctx context.Context) error {
		<-ctx.Done()

		return ctx.Err()
	})

	// the connect timeout of the driver (one second, the smallest the URI takes) ends the read long before the request
	// timeout (30s) does
	store := storeOn(t, srv.URI(reader, readerPW)+"&connect_timeout=1", nil)

	ctx := t.Context()

	_, err := read(ctx, store, keyFlags, "")
	require.NoError(t, ctx.Err())
	require.ErrorIs(t, err, context.DeadlineExceeded)

	fetch, ok := errors.AsType[*objectstore.FetchError](err)
	require.True(t, ok)
	assert.Equal(t, objectstore.ReasonError, fetch.Reason)
	assert.True(t, fetch.Retryable)
}

func TestPostgresStore_StartParameters(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name            string
		suffix          string
		wantApplication string
	}{
		{name: "the relay names itself", wantApplication: "semaphore"},
		{name: "the URI names the application", suffix: "&application_name=mine", wantApplication: "mine"},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			srv := pgfake.New(t)
			srv.Set("", table, goffRows()...)

			store := storeOn(t, srv.URI(reader, readerPW)+tcase.suffix, nil)

			_, err := read(t.Context(), store, keyFlags, "")
			require.NoError(t, err)

			starts := srv.StartupParams()
			require.Len(t, starts, 1)
			assert.Equal(t, tcase.wantApplication, starts[0]["application_name"])
		})
	}
}
