package valkeydial_test

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/dialkit"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/dialtest"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/valkeydial"
	"github.com/blackbirdworks/semaphore/modules/core/segment/valkeysegment"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"github.com/blackbirdworks/semaphore/pkgs/valkeyerr"
)

// Dialer is the one way the relay makes the client of a valkey connection: it connects when it is made, closes with
// its owner, and a failure is the class of the failure, never an address or a secret.
func TestDialer_Client(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr error
		name    string
		body    string
		login   bool
	}{
		{name: "a server that answers", body: suiteSettings},
		{
			name: "a login that the server refuses", login: true,
			body:    suiteSettings + ", username: u, password: {fromEnv: SEGPASS}",
			wantErr: dialkit.ErrCredentials,
		},
		{name: "a password that is not set", body: suiteSettings + ", password: {fromEnv: MISSING}", wantErr: nil},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			stub := dialtest.StartStub(t, nil, nil)
			if tt.login {
				stub.RequireAuth("u", "not-the-password")
			}

			conn := valkeyConn(t, "addresses: [\""+stub.Address()+"\"], "+tt.body)
			secrets := bootstrap.LoadOptions{
				LookupEnv:          dialtest.SecretEnv,
				ReadFile:           nil,
				AllowInlineSecrets: false,
				SkipRelayChecks:    false,
			}

			client, err := valkeydial.Dialer(conn.Valkey, secrets, tracing.Providers{})()

			switch {
			case tt.wantErr != nil:
				require.ErrorIs(t, err, tt.wantErr)
				assert.NotContains(t, err.Error(), stub.Address())
			case tt.name == "a password that is not set":
				require.Error(t, err)
			default:
				require.NoError(t, err)
				client.Close()
			}
		})
	}

	t.Run("a server that cannot be reached", func(t *testing.T) {
		t.Parallel()

		conn := valkeyConn(t, "addresses: [\"127.0.0.1:1\"], "+suiteSettings+", timeouts: {connect: 1s}")

		_, err := valkeydial.Dialer(conn.Valkey, bootstrap.LoadOptions{
			LookupEnv:          nil,
			ReadFile:           nil,
			AllowInlineSecrets: false,
			SkipRelayChecks:    false,
		}, tracing.Providers{})()
		require.ErrorIs(t, err, valkeysegment.ErrUnavailable)
	})
}

// Dialer makes the client when it is called, not before.
func TestDialer_Lazy(t *testing.T) {
	t.Parallel()

	stub := dialtest.StartStub(t, nil, nil)
	conn := valkeyConn(t, "addresses: [\""+stub.Address()+"\"], "+suiteSettings)

	dial := valkeydial.Dialer(conn.Valkey, bootstrap.LoadOptions{
		LookupEnv:          nil,
		ReadFile:           nil,
		AllowInlineSecrets: false,
		SkipRelayChecks:    false,
	}, tracing.Providers{})

	assert.Empty(t, stub.Commands(), "nothing is sent before the call")

	client, err := dial()
	require.NoError(t, err)
	client.Close()
	assert.NotEmpty(t, stub.Commands())

	bad := valkeydial.Dialer(valkeyConn(t, "addresses: [\"127.0.0.1:1\"], "+suiteSettings).Valkey,
		bootstrap.LoadOptions{
			LookupEnv:          nil,
			ReadFile:           nil,
			AllowInlineSecrets: false,
			SkipRelayChecks:    false,
		}, tracing.Providers{})
	_, err = bad()
	require.Error(t, err)
}

// A server that is loading is retried a few times when the connection retries, then its answer comes back: the store
// reports a server error that a later poll retries, never a timeout that hides the answer.
func TestDialer_LoadingServer(t *testing.T) {
	t.Parallel()

	const loading = "-LOADING Redis is loading the dataset in memory\r\n"

	tests := []struct {
		name         string
		settings     string
		loadingTimes int
		wantLoading  bool
		wantReads    int
		// wantMoreReads is the least count of reads of a row that retries until its bound
		wantMoreReads int
	}{
		{
			// half of the lookup timeout bounds the retries of a loading server: the answer comes back before the deadline
			name: "loading for ever", settings: suiteSettings + ", retry: {}, lookupTimeout: 100ms", loadingTimes: -1,
			wantLoading: true, wantMoreReads: 4,
		},
		{
			name: "loading twice, then the value", settings: suiteSettings + ", retry: {}", loadingTimes: 2,
			wantReads: 3,
		},
		{
			name: "no retry: the answer at once", settings: suiteSettings, loadingTimes: -1,
			wantLoading: true, wantReads: 1,
		},
		{
			name: "attempts 0 retries nothing", settings: suiteSettings + ", retry: {attempts: 0}", loadingTimes: -1,
			wantLoading: true, wantReads: 1,
		},
		{
			name:         "a block with attempts and backoff retries",
			settings:     suiteSettings + ", retry: {attempts: 1, backoff: 1s}",
			loadingTimes: 2, wantReads: 3,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			stub := dialtest.StartStub(t, nil, map[string]string{"k": "v"})

			conn := valkeyConn(t, "addresses: [\""+stub.Address()+"\"], "+tt.settings)

			client, err := valkeydial.Dialer(conn.Valkey, bootstrap.LoadOptions{
				LookupEnv:          nil,
				ReadFile:           nil,
				AllowInlineSecrets: false,
				SkipRelayChecks:    false,
			}, tracing.Providers{})()
			require.NoError(t, err)

			t.Cleanup(client.Close)

			if tt.loadingTimes < 0 {
				stub.FailCommand("get", loading)
			} else {
				stub.FailCommandTimes("get", loading, tt.loadingTimes)
			}

			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()

			value, err := client.Do(ctx, client.B().Get().Key("k").Build()).ToString()

			require.NoError(t, ctx.Err(), "the answer came back long before the deadline")

			if tt.wantLoading {
				reply, isReply := valkeyerr.Reply(err)
				require.True(t, isReply, "the server error, not a timeout")
				assert.True(t, reply.IsLoading())
			} else {
				require.NoError(t, err)
				assert.Equal(t, "v", value)
			}

			reads := 0

			for _, args := range stub.Commands() {
				if strings.EqualFold(args[0], "get") {
					reads++
				}
			}

			if tt.wantMoreReads > 0 {
				assert.GreaterOrEqual(t, reads, tt.wantMoreReads, "a loading server is retried first")
			} else {
				assert.Equal(t, tt.wantReads, reads)
			}
		})
	}
}

// The waits of a loading server add up to the bound exactly, never over it, and then the retry stops.
func TestClientOption_LoadingWaitsAddUpToTheBound(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		settings  string
		wantBound time.Duration
	}{
		{name: "half of the lookup timeout", settings: "lookupTimeout: 100ms", wantBound: 50 * time.Millisecond},
		{name: "half of timeouts.io", settings: "timeouts: {io: 1s}", wantBound: 500 * time.Millisecond},
		{name: "one second when nothing is set", settings: "", wantBound: time.Second},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			stub := dialtest.StartStub(t, nil, map[string]string{"k": "v"})
			stub.FailCommand("get", "-LOADING x\r\n")

			plain := valkeyConn(t, "addresses: [\""+stub.Address()+"\"], "+suiteSettings)

			client, err := valkeydial.Dialer(plain.Valkey, bootstrap.LoadOptions{
				LookupEnv:          nil,
				ReadFile:           nil,
				AllowInlineSecrets: false,
				SkipRelayChecks:    false,
			}, tracing.Providers{})()
			require.NoError(t, err)

			t.Cleanup(client.Close)

			loading := client.Do(t.Context(), client.B().Get().Key("k").Build()).Error()
			require.Error(t, loading)

			body := "addresses: [\"x:1\"], " + suiteSettings + ", retry: {}"
			if tt.settings != "" {
				body += ", " + tt.settings
			}

			opt, _, err := valkeydial.ClientOption(valkeyConn(t, body).Valkey, bootstrap.LoadOptions{
				LookupEnv:          nil,
				ReadFile:           nil,
				AllowInlineSecrets: false,
				SkipRelayChecks:    false,
			})
			require.NoError(t, err)

			var total time.Duration

			stopped := false

			for attempts := 1; attempts <= 100; attempts++ {
				delay := opt.RetryDelay(attempts, client.B().Get().Key("k").Build(), loading)
				if delay < 0 {
					stopped = true

					break
				}

				total += delay
			}

			assert.True(t, stopped, "the retry of a loading server stops")
			assert.Equal(t, tt.wantBound, total, "the waits add up to the bound")
		})
	}
}

// A password file that is empty when the client logs in (a rotation in progress) is a setting to fix, not an outage:
// the error names the setting and the class of an unresolved secret, never the value and never "unavailable".
func TestDialer_UnresolvedSecretAtLoginIsNotAnOutage(t *testing.T) {
	t.Parallel()

	stub := dialtest.StartStub(t, nil, nil)

	var reads atomic.Int32

	secrets := bootstrap.LoadOptions{
		ReadFile: func(string) ([]byte, error) {
			if reads.Add(1) == 1 {
				return []byte("pw-A"), nil // the first read builds the options
			}

			return []byte("  \n"), nil // the read of the login finds the file emptied
		},
		LookupEnv:          nil,
		AllowInlineSecrets: false,
		SkipRelayChecks:    false,
	}

	conn := valkeyConn(t,
		"addresses: [\""+stub.Address()+"\"], "+suiteSettings+", password: {fromFile: "+secretFile+"}")

	_, err := valkeydial.Dialer(conn.Valkey, secrets, tracing.Providers{})()
	require.ErrorIs(t, err, bootstrap.ErrSecretUnresolved)
	require.NotErrorIs(t, err, valkeysegment.ErrUnavailable)
	assert.Contains(t, err.Error(), "password")
	assert.NotContains(t, err.Error(), "pw-A")
	assert.NotContains(t, err.Error(), stub.Address())
}
