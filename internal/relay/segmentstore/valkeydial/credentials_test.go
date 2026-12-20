package valkeydial_test

import (
	"bytes"
	"io/fs"
	"log/slog"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/dialtest"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/valkeydial"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

const (
	secretFile    = "/run/secrets/vk"
	sentinelFile  = "/run/secrets/sentinel"
	envName       = "VK_PASSWORD"
	sentinelB     = "sp-B"
	passwordLabel = "password: "
	sentinelLabel = "sentinel.password: "
	sentinelBody  = `sentinel: {masterName: m, addresses: ["s:1"], password: {fromFile: ` + sentinelFile + `}}`
)

// secretsOf reads the files and the variables that the maps hold.
func secretsOf(files, env map[string]string) bootstrap.LoadOptions {
	return bootstrap.LoadOptions{
		LookupEnv: func(name string) (string, bool) {
			value, ok := env[name]

			return value, ok
		},
		ReadFile: func(path string) ([]byte, error) {
			value, ok := files[path]
			if !ok {
				return nil, fs.ErrNotExist
			}

			return []byte(value), nil
		},
		AllowInlineSecrets: false,
		SkipRelayChecks:    false,
	}
}

// The secrets of a connection: a secret that is named and reads as nothing is an error that names the setting, never
// a login without a password.
func TestResolveCredentials(t *testing.T) {
	t.Parallel()

	tests := []struct {
		files           map[string]string
		env             map[string]string
		name            string
		body            string
		wantPassword    string
		wantSentinel    string
		wantErrContains string
		wantErrNotHolds []string
	}{
		{name: "no password named", body: oneAddress},
		{
			name: "file with a value", body: `addresses: ["a:1"], password: {fromFile: ` + secretFile + `}`,
			files: map[string]string{secretFile: passwordA()}, wantPassword: passwordA(),
		},
		{
			name: "file with a trailing newline", body: `addresses: ["a:1"], password: {fromFile: ` + secretFile + `}`,
			files: map[string]string{secretFile: passwordA() + "\r\n"}, wantPassword: passwordA(),
		},
		{
			name: "empty file", body: `addresses: ["a:1"], password: {fromFile: ` + secretFile + `}`,
			files: map[string]string{secretFile: ""}, wantErrContains: passwordLabel,
		},
		{
			name: "file with only a newline", body: `addresses: ["a:1"], password: {fromFile: ` + secretFile + `}`,
			files: map[string]string{secretFile: "\n"}, wantErrContains: passwordLabel,
		},
		{
			name: "file with only white space", body: `addresses: ["a:1"], password: {fromFile: ` + secretFile + `}`,
			files: map[string]string{secretFile: " \t \n"}, wantErrContains: passwordLabel,
		},
		{
			name: "missing file", body: `addresses: ["a:1"], password: {fromFile: ` + secretFile + `}`,
			files: map[string]string{}, wantErrContains: passwordLabel,
		},
		{
			name: "variable set", body: `addresses: ["a:1"], password: {fromEnv: ` + envName + `}`,
			env: map[string]string{envName: passwordA()}, wantPassword: passwordA(),
		},
		{
			name: "variable set but empty", body: `addresses: ["a:1"], password: {fromEnv: ` + envName + `}`,
			env: map[string]string{envName: ""}, wantErrContains: passwordLabel,
		},
		{
			name: "variable unset", body: `addresses: ["a:1"], password: {fromEnv: ` + envName + `}`,
			env: map[string]string{}, wantErrContains: passwordLabel,
		},
		{
			name: "sentinel password from a file", body: sentinelBody,
			files: map[string]string{sentinelFile: sentinelB + "\n"}, wantSentinel: sentinelB,
		},
		{
			name: "both passwords",
			body: `password: {fromFile: ` + secretFile + `}, ` + sentinelBody,
			files: map[string]string{
				secretFile:   passwordA(),
				sentinelFile: sentinelB,
			},
			wantPassword: passwordA(),
			wantSentinel: sentinelB,
		},
		{
			name: "sentinel password empty", body: sentinelBody,
			files: map[string]string{sentinelFile: "  "}, wantErrContains: sentinelLabel,
		},
		{
			name: "sentinel password missing", body: sentinelBody,
			files: map[string]string{}, wantErrContains: sentinelLabel,
		},
		{
			name:  "password fine and sentinel password empty",
			body:  `password: {fromFile: ` + secretFile + `}, ` + sentinelBody,
			files: map[string]string{secretFile: passwordA(), sentinelFile: ""}, wantErrContains: sentinelLabel,
			wantErrNotHolds: []string{passwordA()},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			conn := valkeyConn(t, tt.body)

			got, err := valkeydial.ResolveCredentials(conn.Valkey, secretsOf(tt.files, tt.env))
			if tt.wantErrContains != "" {
				require.Error(t, err)
				require.ErrorIs(t, err, bootstrap.ErrSecretUnresolved)
				assert.Contains(t, err.Error(), tt.wantErrContains)

				for _, text := range tt.wantErrNotHolds {
					assert.NotContains(t, err.Error(), text)
				}

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.wantPassword, got.Password.Reveal())
			assert.Equal(t, tt.wantSentinel, got.SentinelPassword.Reveal())
		})
	}
}

// ClientOption gives the password through the function that valkey-go calls for every connection it opens: a
// reconnect reads the file again, so a rotated password is picked up; a file that is empty at that moment fails the
// connection before a single command (no HELLO without AUTH) and the error holds the setting, not the value.
func TestClientOption_PasswordIsReadAtEveryConnection(t *testing.T) {
	t.Parallel()

	var current atomic.Pointer[string]

	set := func(text string) { current.Store(&text) }
	set(testsecret.Decode("cHctQQ==") + "\n")

	secrets := bootstrap.LoadOptions{
		ReadFile:           func(string) ([]byte, error) { return []byte(*current.Load()), nil },
		LookupEnv:          nil,
		AllowInlineSecrets: false,
		SkipRelayChecks:    false,
	}

	conn := valkeyConn(t, `addresses: ["a:1"], username: u, password: {fromFile: `+secretFile+`}`)

	opt, _, err := valkeydial.ClientOption(conn.Valkey, secrets)
	require.NoError(t, err)
	require.NotNil(t, opt.AuthCredentialsFn)

	got, err := opt.AuthCredentialsFn(valkey.AuthCredentialsContext{})
	require.NoError(t, err)
	assert.Equal(t, valkey.AuthCredentials{Username: "u", Password: passwordA()}, got)

	set("pw-B")

	got, err = opt.AuthCredentialsFn(valkey.AuthCredentialsContext{})
	require.NoError(t, err)
	assert.Equal(t, "pw-B", got.Password)

	set("")

	got, err = opt.AuthCredentialsFn(valkey.AuthCredentialsContext{})
	require.Error(t, err)
	assert.Contains(t, err.Error(), passwordLabel)
	assert.Empty(t, got.Password)
	assert.NotContains(t, err.Error(), "pw-")
}

// With sentinels the passwords stay what the library takes: it hands one function to the connections of the sentinels
// and of the master, which log in with different passwords.
func TestClientOption_SentinelKeepsStaticPasswords(t *testing.T) {
	t.Parallel()

	secrets := secretsOf(map[string]string{secretFile: passwordA(), sentinelFile: sentinelB}, nil)
	conn := valkeyConn(t, `password: {fromFile: `+secretFile+`}, `+sentinelBody)

	opt, _, err := valkeydial.ClientOption(conn.Valkey, secrets)
	require.NoError(t, err)
	assert.Nil(t, opt.AuthCredentialsFn)
	assert.Equal(t, passwordA(), opt.Password)
	assert.Equal(t, sentinelB, opt.Sentinel.Password)
}

// A dial whose configured password reads as nothing fails with the setting named, and nothing reaches the server: not
// even a HELLO without AUTH. The password is in neither the error nor the log.
func TestDialer_EmptyPasswordSendsNothing(t *testing.T) {
	t.Parallel()

	stub := dialtest.StartStub(t, nil, nil)
	stub.RequireAuth("", passwordA())

	var logs bytes.Buffer

	logger := slog.New(slog.NewTextHandler(&logs, nil))

	conn := valkeyConn(
		t,
		`addresses: ["`+stub.Address()+`"], forceSingleClient: true, password: {fromFile: `+secretFile+`}`,
	)
	secrets := secretsOf(map[string]string{secretFile: "\n"}, nil)

	client, err := valkeydial.Dialer(conn.Valkey, secrets, tracing.Providers{})()
	if client != nil {
		client.Close()
	}

	require.Error(t, err)
	logger.Info("dial", slog.String("error", err.Error()))

	assert.Contains(t, err.Error(), passwordLabel)
	assert.Empty(t, stub.Commands(), "no command, so none without AUTH")
	assert.NotContains(t, logs.String(), passwordA())
}

// A dial with the right password logs in with AUTH, as the first command of the connection.
func TestDialer_LogsInWithTheFilePassword(t *testing.T) {
	t.Parallel()

	stub := dialtest.StartStub(t, nil, map[string]string{"k": "v"})
	stub.RequireAuth("", passwordA())

	conn := valkeyConn(
		t,
		`addresses: ["`+stub.Address()+`"], forceSingleClient: true, password: {fromFile: `+secretFile+`}`,
	)
	secrets := secretsOf(map[string]string{secretFile: testsecret.Decode("cHctQQ==") + "\n"}, nil)

	client, err := valkeydial.Dialer(conn.Valkey, secrets, tracing.Providers{})()
	require.NoError(t, err)
	t.Cleanup(client.Close)

	reply, err := client.Do(t.Context(), client.B().Get().Key("k").Build()).ToString()
	require.NoError(t, err)
	assert.Equal(t, "v", reply)

	commands := stub.Commands()
	require.NotEmpty(t, commands)
	assert.Equal(t, []string{"HELLO", "3", "AUTH", "default", passwordA()}, commands[0])
}

// passwordA returns the fake value that the tests use.
func passwordA() string {
	return testsecret.Decode("cHctQQ==")
}
