package redisdial_test

import (
	"os"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/redisdial"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/modules/core/segment/redissegment"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"github.com/blackbirdworks/semaphore/testhelpers/respfake"
)

// secretSource is a password secret that a test rotates: a file with a current content that can be taken away.
type secretSource struct {
	content string
	mu      sync.Mutex
	reads   atomic.Int64
	gone    bool
}

func (s *secretSource) set(content string, gone bool) {
	s.mu.Lock()
	s.content, s.gone = content, gone
	s.mu.Unlock()
}

func (s *secretSource) options() bootstrap.LoadOptions {
	return bootstrap.LoadOptions{
		ReadFile: func(string) ([]byte, error) {
			s.reads.Add(1)

			s.mu.Lock()
			defer s.mu.Unlock()

			if s.gone {
				return nil, os.ErrNotExist
			}

			return []byte(s.content + "\n"), nil
		},
		LookupEnv:          nil,
		AllowInlineSecrets: false,
		SkipRelayChecks:    false,
	}
}

// newConnection parses a redis connection to the fake with the body given after the address.
func newConnection(t *testing.T, srv *respfake.Server, src *secretSource, extra string) *bootstrap.RedisConnection {
	t.Helper()

	doc := "version: 2\nconnections:\n  c: {type: redis, addresses: [\"" + srv.Addr + "\"]" + extra + "}\n"

	cfg, err := bootstrap.Parse([]byte(doc), nil, src.options())
	require.NoError(t, err)

	conn := cfg.Connections["c"]

	return conn.Redis
}

// Every connection of a client logs in with the secret as it reads when the connection is made: a rotation before the
// first connection, and one before a reconnect, both reach the server.
func TestNewClient_ReadsEveryConnection(t *testing.T) {
	t.Parallel()

	src := &secretSource{content: oldPassword()}
	srv := respfake.ServeRecording(t, respfake.HelloRESP2, "+PONG\r\n")
	conn := newConnection(t, srv, src, passwordFromFile())

	client, err := redisdial.NewClient(conn, src.options(), tracing.Providers{})
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, client.Close()) })

	// the secret and the server change after the client was made and before it connects
	src.set(newPassword(), false)

	require.NoError(t, client.Ping(t.Context()).Err())
	assert.Equal(t, []string{newPassword()}, srv.Passwords(), "the first connection reads the secret of its time")

	src.set("third-secret-C", false)
	srv.DropConnections()

	require.NoError(t, client.Ping(t.Context()).Err())
	assert.Equal(t, []string{newPassword(), "third-secret-C"}, srv.Passwords())
}

// A pool that opens its connections together logs each one in with the current secret.
func TestNewClient_PoolLogsInWithCurrentSecret(t *testing.T) {
	t.Parallel()

	const workers = 10

	src := &secretSource{content: newPassword()}
	srv := respfake.ServeRecording(t, respfake.HelloRESP2, "+PONG\r\n")
	conn := newConnection(t, srv, src, passwordFromFile()+", poolSize: 10")

	client, err := redisdial.NewClient(conn, src.options(), tracing.Providers{})
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, client.Close()) })

	var wg sync.WaitGroup

	for range workers {
		wg.Go(func() { assert.NoError(t, client.Ping(t.Context()).Err()) })
	}

	wg.Wait()

	logins := srv.Passwords()
	require.NotEmpty(t, logins)

	for _, login := range logins {
		assert.Equal(t, newPassword(), login)
	}
}

// A connection that names no password, or only a user name, sends no login.
func TestNewClient_NoPassword(t *testing.T) {
	t.Parallel()

	tests := map[string]string{"nothing named": "", "user name only": ", username: bob"}

	for name, extra := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			src := &secretSource{}
			srv := respfake.ServeRecording(t, respfake.HelloRESP2, "+PONG\r\n")
			conn := newConnection(t, srv, src, extra)

			client, err := redisdial.NewClient(conn, src.options(), tracing.Providers{})
			require.NoError(t, err)
			t.Cleanup(func() { assert.NoError(t, client.Close()) })

			require.NoError(t, client.Ping(t.Context()).Err())
			assert.Empty(t, srv.Passwords(), "no AUTH is sent")
			assert.Zero(t, src.reads.Load(), "no secret is read")
		})
	}
}

// A secret that cannot be read when a connection is made fails the login with the setting name only, never the path,
// the text of the file system or a value; the next connection after the secret is back logs in.
func TestNewClient_RereadFails(t *testing.T) {
	t.Parallel()

	src := &secretSource{content: oldPassword()}
	srv := respfake.ServeRecording(t, respfake.HelloRESP2, "+PONG\r\n")
	conn := newConnection(t, srv, src, passwordFromFile())

	client, err := redisdial.NewClient(conn, src.options(), tracing.Providers{})
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, client.Close()) })

	require.NoError(t, client.Ping(t.Context()).Err())

	src.set(newPassword(), true)
	srv.DropConnections()

	err = client.Ping(t.Context()).Err()
	require.ErrorIs(t, err, bootstrap.ErrSecretUnresolved)
	assert.Equal(t, "password: secret cannot be resolved", err.Error())
	assert.NotContains(t, err.Error(), secretFile())
	assert.NotContains(t, err.Error(), os.ErrNotExist.Error())
	assert.NotContains(t, err.Error(), oldPassword())
	assert.NotContains(t, err.Error(), newPassword())

	src.set(newPassword(), false)

	require.NoError(t, client.Ping(t.Context()).Err())
	assert.Equal(t, []string{oldPassword(), newPassword()}, srv.Passwords())
}

// A password that the secret names and that reads as nothing is refused, as the valkey connection refuses it: it must
// never become a login without a password. A re-read that finds the file blank fails the login the same way.
func TestNewClient_BlankPassword(t *testing.T) {
	t.Parallel()

	src := &secretSource{content: oldPassword()}
	srv := respfake.ServeRecording(t, respfake.HelloRESP2, "+PONG\r\n")
	conn := newConnection(t, srv, src, passwordFromFile())

	client, err := redisdial.NewClient(conn, src.options(), tracing.Providers{})
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, client.Close()) })

	src.set("  ", false)

	err = client.Ping(t.Context()).Err()
	require.ErrorIs(t, err, bootstrap.ErrSecretUnresolved)
	assert.Empty(t, srv.Passwords(), "no connection logs in without a password")

	_, err = redisdial.NewClient(conn, src.options(), tracing.Providers{})
	require.EqualError(t, err, "password: secret cannot be resolved: the value is empty")
}

// Dial preserves bootstrap.ErrSecretUnresolved when Ping fails because a rotated password secret became blank or
// unreadable between client creation and the initial Ping.
func TestDial_BlankPassword(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		readTwo        string
		readTwoMissing bool
	}{
		{name: "blanked during Ping", readTwo: "   "},
		{name: "removed during Ping", readTwoMissing: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := respfake.ServeRecording(t, respfake.HelloRESP2, "+PONG\r\n")
			src := &secretSource{content: oldPassword()}
			conn := newConnection(t, srv, src, passwordFromFile())

			var dialReads atomic.Int32

			opts := bootstrap.LoadOptions{
				ReadFile: func(string) ([]byte, error) {
					n := dialReads.Add(1)
					if n == 1 {
						return []byte(oldPassword() + "\n"), nil
					}

					if tt.readTwoMissing {
						return nil, os.ErrNotExist
					}

					return []byte(tt.readTwo + "\n"), nil
				},
				LookupEnv:          nil,
				AllowInlineSecrets: false,
				SkipRelayChecks:    false,
			}

			plan := redisdial.New().Plan(&bootstrap.Connection{Redis: conn}, &segmentstore.Env{Secrets: opts})
			_, err := plan.Dial(t.Context())

			require.ErrorIs(t, err, bootstrap.ErrSecretUnresolved)
			require.NotErrorIs(t, err, redissegment.ErrUnavailable)
			assert.NotContains(t, err.Error(), secretFile())
			assert.NotContains(t, err.Error(), os.ErrNotExist.Error())
			assert.Empty(t, srv.Passwords(), "no connection logs in with an empty or missing secret")
		})
	}
}

func oldPassword() string {
	return testsecret.Decode("b2xkLXNlY3JldC1B")
}

func newPassword() string {
	return testsecret.Decode("bmV3LXNlY3JldC1C")
}

func secretFile() string {
	return "/run/secrets/redis-password"
}

func passwordFromFile() string {
	return ", password: {fromFile: " + secretFile() + "}"
}
