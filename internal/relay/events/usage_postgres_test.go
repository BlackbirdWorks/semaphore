package events_test

import (
	"context"
	"net"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/events"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
)

// openPostgresSource builds the entry of kind postgresql on the URI and returns its reader source.
func openPostgresSource(t *testing.T, uri string) *events.UsageSource {
	t.Helper()

	cfg, opts := parseDoc(
		t,
		postgresConnections+"exporters:\n  e: {kind: postgresql, connection: db, eventType: usage}\n",
		map[string]string{envPGURI: uri},
	)

	built, err := events.Builder{Secrets: opts}.Exporters(t.Context(), events.SpecsFrom(cfg))
	require.NoError(t, err)
	require.Len(t, built, 1)
	require.NotNil(t, built[0].Usage)

	return built[0].Usage
}

// A database that does not answer fails the open with a class: no address, user, password or database in the text.
func TestUsageSource_PostgresUnreachable(t *testing.T) {
	t.Parallel()

	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)

	gone := listener.Addr().String()
	require.NoError(t, listener.Close())

	source := openPostgresSource(
		t,
		"postgres://usr:"+testsecret.Decode(
			"czNjcmV0LXBnLXBhc3M=",
		)+"@"+gone+"/dbname7?sslmode=disable&connect_timeout=1",
	)

	reader, closer, err := source.Open(t.Context())
	require.ErrorIs(t, err, store.ErrUnavailable)
	assert.Nil(t, reader)
	assert.Nil(t, closer)

	for _, secret := range []string{"127.0.0.1", "s3cret-pg-pass", "usr", "dbname7"} {
		assert.NotContains(t, err.Error(), secret)
	}
}

// An open whose context is over gives the error of the context.
func TestUsageSource_PostgresOpenContext(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	_, closer, err := openPostgresSource(t, pgURI()).Open(ctx)
	require.ErrorIs(t, err, context.Canceled)
	assert.Nil(t, closer)
}

// A URI the driver cannot parse fails the open with no part of the URI in the text.
func TestUsageSource_PostgresBadURI(t *testing.T) {
	t.Parallel()

	_, closer, err := openPostgresSource(
		t,
		"postgres://usr:"+testsecret.Decode("czNjcmV0LXBnLXBhc3M=")+"@h:notaport/db",
	).Open(t.Context())
	require.Error(t, err)
	assert.Nil(t, closer)
	assert.NotContains(t, err.Error(), "s3cret-pg-pass")
}
