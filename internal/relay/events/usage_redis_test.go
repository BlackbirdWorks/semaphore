package events_test

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/events"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
	"github.com/blackbirdworks/semaphore/testhelpers/valkeyfake"
)

// openRedisSource builds the entry of kind redis on the address and returns its reader source.
func openRedisSource(t *testing.T, address string) *events.UsageSource {
	t.Helper()

	cfg, opts := parseDoc(t, "version: 2\nconnections:\n  store: {type: redis, addresses: [\""+address+
		"\"], timeouts: {connect: 1s}}\nexporters:\n  e: {kind: redis, connection: store, eventType: usage}\n", nil)

	built, err := events.Builder{Secrets: opts}.Exporters(t.Context(), events.SpecsFrom(cfg))
	require.NoError(t, err)
	require.Len(t, built, 1)
	require.NotNil(t, built[0].Usage)

	return built[0].Usage
}

// The open of the reader source pings the server and gives a store that reads: a missing flag set is empty.
func TestUsageSource_RedisOpens(t *testing.T) {
	t.Parallel()

	source := openRedisSource(t, valkeyfake.Start(t, time.Now).Addr())

	reader, closer, err := source.Open(t.Context())
	require.NoError(t, err)

	got, err := reader.LastUsed(t.Context(), "set", []string{"flag"})
	require.NoError(t, err)
	assert.Equal(t, []usage.KeyLastUsed{{Key: "flag"}}, got)
	require.NoError(t, closer.Close())
}

// A server that does not answer fails the open with a class: no address in the text.
func TestUsageSource_RedisUnreachable(t *testing.T) {
	t.Parallel()

	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)

	gone := listener.Addr().String()
	require.NoError(t, listener.Close())

	_, _, err = openRedisSource(t, gone).Open(t.Context())
	require.Error(t, err)
	assert.NotContains(t, err.Error(), "127.0.0.1")
	assert.Contains(t, err.Error(), "unavailable")
	assert.NotErrorIs(t, err, context.DeadlineExceeded)
}

// A server that refuses the ping fails the open with the class "replied" and its code word only: no address, no key.
// (A dropped connection is retried by the client, so it cannot fail the ping once.)
func TestUsageSource_RedisRefusedPing(t *testing.T) {
	t.Parallel()

	tests := map[string]struct {
		wantIs   error
		inject   func(fake *valkeyfake.Store)
		wantText string
	}{
		"error reply": {
			inject:   func(fake *valkeyfake.Store) { fake.InjectPingReply("NOPERM no access to 'secret-key'") },
			wantText: "replied NOPERM",
			wantIs:   store.ErrReplied,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			fake := valkeyfake.Start(t, time.Now)
			tt.inject(fake)

			_, closer, err := openRedisSource(t, fake.Addr()).Open(t.Context())
			require.ErrorIs(t, err, tt.wantIs)
			assert.Nil(t, closer)
			assert.Contains(t, err.Error(), tt.wantText)
			assert.NotContains(t, err.Error(), "127.0.0.1")
			assert.NotContains(t, err.Error(), "secret-key")

			// the client that made the ping is closed: the server sees no connection left
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()

			require.NoError(t, fake.WaitOpenConns(ctx, 0))
		})
	}
}

// An open whose context is over gives the error of the context, which the relay logs as a timeout or a cancel; an
// outage with a live context is never one of them.
func TestUsageSource_RedisOpenContext(t *testing.T) {
	t.Parallel()

	tests := map[string]struct {
		ctx    func(parent context.Context) (context.Context, context.CancelFunc)
		wantIs error
	}{
		"cancelled": {
			ctx: func(parent context.Context) (context.Context, context.CancelFunc) {
				ctx, cancel := context.WithCancel(parent)
				cancel()

				return ctx, cancel
			},
			wantIs: context.Canceled,
		},
		"expired": {
			ctx: func(parent context.Context) (context.Context, context.CancelFunc) {
				return context.WithDeadline(parent, time.Unix(0, 0))
			},
			wantIs: context.DeadlineExceeded,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			source := openRedisSource(t, valkeyfake.Start(t, time.Now).Addr())

			ctx, cancel := tt.ctx(t.Context())
			defer cancel()

			_, closer, err := source.Open(ctx)
			require.ErrorIs(t, err, tt.wantIs)
			assert.Nil(t, closer)
		})
	}
}
