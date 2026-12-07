package redisdial_test

import (
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/redisdial"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"github.com/blackbirdworks/semaphore/testhelpers/respfake"
)

const firstPassword = "pass-1"

// The first connection of a client logs in with the password that was read at build time, and a connection made after
// the server dropped the first one reads the secret again, so a rotated password is picked up on reconnect.
func TestNewClientWith_RereadsOnReconnect(t *testing.T) {
	t.Parallel()

	var reads atomic.Int64

	secrets := bootstrap.LoadOptions{LookupEnv: func(name string) (string, bool) {
		if name != "P" {
			return "", false
		}

		return "pass-" + strconv.FormatInt(reads.Add(1), 10), true
	}}

	srv := respfake.ServeRecording(t, respfake.HelloRESP2, "+PONG\r\n")
	doc := "version: 2\nconnections:\n  c: {type: redis, addresses: [\"" + srv.Addr + "\"], password: {fromEnv: P}}\n"

	cfg, err := bootstrap.Parse([]byte(doc), nil, secrets)
	require.NoError(t, err)

	conn := cfg.Connections["c"]

	reads.Store(0)

	passwords, err := redisdial.ResolvePasswords(conn.Redis, secrets)
	require.NoError(t, err)
	require.EqualValues(t, 1, reads.Load())

	client, err := redisdial.NewClientWith(conn.Redis, passwords, secrets, tracing.Providers{})
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, client.Close()) })

	require.NoError(t, client.Ping(t.Context()).Err())
	assert.EqualValues(t, 1, reads.Load(), "the first connection uses the password of the build")
	assert.Equal(t, []string{firstPassword}, srv.Passwords())

	srv.DropConnections()

	require.NoError(t, client.Ping(t.Context()).Err())
	assert.Equal(t, []string{firstPassword, "pass-2"}, srv.Passwords(), "the next connection reads the secret again")
}

// A secret that cannot be read when the client reconnects fails the login with the setting name and nothing of the
// value; the client keeps no stale password.
func TestNewClientWith_RereadFails(t *testing.T) {
	t.Parallel()

	var gone atomic.Bool

	secrets := bootstrap.LoadOptions{LookupEnv: func(name string) (string, bool) {
		if name != "P" || gone.Load() {
			return "", false
		}

		return firstPassword, true
	}}

	srv := respfake.ServeRecording(t, respfake.HelloRESP2, "+PONG\r\n")
	doc := "version: 2\nconnections:\n  c: {type: redis, addresses: [\"" + srv.Addr + "\"], password: {fromEnv: P}}\n"

	cfg, err := bootstrap.Parse([]byte(doc), nil, secrets)
	require.NoError(t, err)

	conn := cfg.Connections["c"]

	passwords, err := redisdial.ResolvePasswords(conn.Redis, secrets)
	require.NoError(t, err)

	client, err := redisdial.NewClientWith(conn.Redis, passwords, secrets, tracing.Providers{})
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, client.Close()) })

	require.NoError(t, client.Ping(t.Context()).Err())

	gone.Store(true)
	srv.DropConnections()

	err = client.Ping(t.Context()).Err()
	require.Error(t, err)
	assert.NotContains(t, err.Error(), firstPassword)
	assert.Equal(t, []string{firstPassword}, srv.Passwords())
}
