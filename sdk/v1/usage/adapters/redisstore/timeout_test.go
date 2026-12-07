package redisstore_test

import (
	"context"
	"testing"
	"time"

	goredis "github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/redisstore"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
	"github.com/blackbirdworks/semaphore/testhelpers/valkeyfake"
)

// A read timeout of the client while the caller's context is alive is an unavailable store, not the deadline of the
// caller: the caller did not set one.
func TestStore_ClientTimeoutIsUnavailable(t *testing.T) {
	t.Parallel()

	const (
		clientTimeout = 50 * time.Millisecond
		safetyNet     = 30 * time.Second
	)

	for name := range storeCalls(context.Background()) {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			server := newFake(t)
			client := goredis.NewUniversalClient(&goredis.UniversalOptions{
				Addrs: []string{server.store.Addr()}, Protocol: 2, DisableIdentity: true, MaxRetries: -1,
				ReadTimeout: clientTimeout,
			})

			t.Cleanup(func() { assert.NoError(t, client.Close()) })

			reader, err := redisstore.New(client, "")
			require.NoError(t, err)

			server.store.Inject(valkeyfake.FaultHang, 0)

			ctx, cancel := context.WithTimeout(t.Context(), safetyNet)
			defer cancel()

			err = storeCalls(ctx)[name](reader)
			require.ErrorIs(t, err, store.ErrUnavailable)
			require.NotErrorIs(t, err, context.DeadlineExceeded)
			require.NoError(t, ctx.Err(), "the caller's context was alive")
		})
	}
}

// A server that takes the connection and never answers ends every read at the read timeout, with the deadline error.
func TestStore_ReadTimeout(t *testing.T) {
	t.Parallel()

	for name := range storeCalls(context.Background()) {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			server := newFake(t)
			server.store.Inject(valkeyfake.FaultHang, 0)

			reader, err := redisstore.New(server.client, "", redisstore.WithReadTimeout(50*time.Millisecond))
			require.NoError(t, err)

			guard, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()

			require.ErrorIs(t, storeCalls(guard)[name](reader), context.DeadlineExceeded)
			require.NoError(t, guard.Err(), "the read ended at its own bound, not at the bound of the test")
		})
	}
}
