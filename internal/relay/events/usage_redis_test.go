package events_test

import (
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/events"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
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

	store, closer, err := source.Open(t.Context())
	require.NoError(t, err)

	got, err := store.LastUsed(t.Context(), "set", []string{"flag"})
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
}
