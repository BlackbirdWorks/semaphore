package redisdial_test

import (
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/redisdial"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

// sentinelSecrets resolves the two passwords of a sentinel connection.
func sentinelSecrets(name string) (string, bool) {
	switch name {
	case "DATA":
		return "data-secret", true
	case "SENTINEL":
		return "sentinel-secret", true
	default:
		return "", false
	}
}

// A sentinel connection becomes the go-redis options of a failover client: the master name, the sentinels as
// addresses, the login of the sentinels and the one of the master apart, the database, the shared TLS setting, and no
// option that reads a replica.
func TestOptions_Sentinel(t *testing.T) {
	t.Parallel()

	doc := "version: 2\nconnections:\n  c:\n    type: redis\n    db: 3\n    username: data-user\n" +
		"    password: {fromEnv: DATA}\n" +
		"    tls: {enable: true, serverName: redis.internal}\n" +
		"    sentinel: {masterName: mymaster, addresses: [\"s1:26379\", \"s2:26379\"], username: sentinel-user, " +
		"password: {fromEnv: SENTINEL}}\n"
	secrets := bootstrap.LoadOptions{
		LookupEnv:          sentinelSecrets,
		ReadFile:           nil,
		AllowInlineSecrets: false,
		SkipRelayChecks:    false,
	}

	cfg, err := bootstrap.Parse([]byte(doc), nil, secrets)
	require.NoError(t, err)

	conn := cfg.Connections["c"]
	opts, err := redisdial.Options(conn.Redis, secrets)
	require.NoError(t, err)

	assert.Equal(t, "mymaster", opts.MasterName)
	assert.Equal(t, []string{"s1:26379", "s2:26379"}, opts.Addrs, "the addresses are the sentinels")
	assert.Equal(t, "sentinel-user", opts.SentinelUsername)
	assert.Equal(t, "data-user", opts.Username)
	assert.Equal(t, "data-secret", opts.Password)
	assert.Equal(t, 3, opts.DB)
	require.NotNil(t, opts.TLSConfig)
	assert.Equal(t, "redis.internal", opts.TLSConfig.ServerName)
	assert.False(t, opts.IsClusterMode)
	assert.False(t, opts.ReadOnly, "reads go to the master")
	assert.False(t, opts.RouteByLatency)
	assert.False(t, opts.RouteRandomly)

	failover := opts.Failover()
	assert.Equal(t, "mymaster", failover.MasterName)
	assert.Equal(t, opts.Addrs, failover.SentinelAddrs)
}

// A sentinel password that cannot be resolved stops the dial and names the key, never the value.
func TestOptions_Sentinel_UnresolvedPassword(t *testing.T) {
	t.Parallel()

	doc := "version: 2\nconnections:\n  c:\n    type: redis\n" +
		"    sentinel: {masterName: m, addresses: [\"s:1\"], password: {fromEnv: SENTINEL}}\n"

	cfg, err := bootstrap.Parse([]byte(doc), nil, bootstrap.LoadOptions{
		LookupEnv:          sentinelSecrets,
		ReadFile:           nil,
		AllowInlineSecrets: false,
		SkipRelayChecks:    false,
	})
	require.NoError(t, err)

	conn := cfg.Connections["c"]
	_, err = redisdial.Options(conn.Redis, noSecrets())
	require.ErrorContains(t, err, "sentinel.password")
}

// The client of a sentinel connection is a failover client and is built without a connection.
func TestNewClient_Sentinel(t *testing.T) {
	t.Parallel()

	doc := "version: 2\nconnections:\n  c:\n    type: redis\n    sentinel: {masterName: m, addresses: [\"127.0.0.1:1\"]}\n"
	cfg, err := bootstrap.Parse([]byte(doc), nil, bootstrap.LoadOptions{
		LookupEnv:          nil,
		ReadFile:           nil,
		AllowInlineSecrets: false,
		SkipRelayChecks:    false,
	})
	require.NoError(t, err)

	conn := cfg.Connections["c"]
	client, err := redisdial.NewClient(conn.Redis, bootstrap.LoadOptions{
		LookupEnv:          nil,
		ReadFile:           nil,
		AllowInlineSecrets: false,
		SkipRelayChecks:    false,
	}, tracing.Providers{})
	require.NoError(t, err)
	require.NoError(t, client.Close())
	assert.Nil(t, client.Cluster(), "a failover client is no cluster client")
}

// noSecrets resolves no variable.
func noSecrets() bootstrap.LoadOptions {
	return bootstrap.LoadOptions{
		LookupEnv:          func(string) (string, bool) { return "", false },
		ReadFile:           nil,
		AllowInlineSecrets: false,
		SkipRelayChecks:    false,
	}
}

// A sentinel connection closes its connections at an age, so that a missed failover message cannot keep one on a
// demoted master: 30s by default, the value of the client section up to 5m, and nothing above. The lifetime plus the
// jitter that go-redis adds at random is bounded the same way.
func TestOptions_Sentinel_ConnectionLifetime(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		client       string
		wantErr      string
		wantLifetime time.Duration
		wantJitter   time.Duration
	}{
		{name: "the default", wantLifetime: 30 * time.Second},
		{name: "a shorter one", client: ", client: {connMaxLifetime: 10s}", wantLifetime: 10 * time.Second},
		{name: "the maximum", client: ", client: {connMaxLifetime: 5m}", wantLifetime: 5 * time.Minute},
		{
			name: "a longer one", client: ", client: {connMaxLifetime: 6m}",
			wantErr: "client.connMaxLifetime: invalid client setting: expected at most 5m0s with sentinel",
		},
		{
			name: "a jitter with the default lifetime", client: ", client: {connMaxLifetimeJitter: 1m}",
			wantLifetime: 30 * time.Second, wantJitter: time.Minute,
		},
		{
			name:   "a jitter that takes the default lifetime over the maximum",
			client: ", client: {connMaxLifetimeJitter: 1h}",
			wantErr: "client.connMaxLifetimeJitter: invalid client setting: " +
				"the lifetime plus the jitter is at most 5m0s",
		},
		{
			name:    "the maximum lifetime and any jitter",
			client:  ", client: {connMaxLifetime: 5m, connMaxLifetimeJitter: 1s}",
			wantErr: "client.connMaxLifetimeJitter: invalid client setting: the lifetime plus the jitter is at most 5m0s",
		},
		{
			name:         "lifetime plus jitter exactly at the maximum",
			client:       ", client: {connMaxLifetime: 4m, connMaxLifetimeJitter: 1m}",
			wantLifetime: 4 * time.Minute, wantJitter: time.Minute,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			doc := "version: 2\nconnections:\n  c: {type: redis, " +
				"sentinel: {masterName: m, addresses: [\"s:1\"]}" + tt.client + "}\n"
			cfg, err := bootstrap.Parse([]byte(doc), nil, bootstrap.LoadOptions{
				LookupEnv:          nil,
				ReadFile:           nil,
				AllowInlineSecrets: false,
				SkipRelayChecks:    false,
			})
			require.NoError(t, err)

			conn := cfg.Connections["c"]
			opts, err := redisdial.Options(conn.Redis, bootstrap.LoadOptions{
				LookupEnv:          nil,
				ReadFile:           nil,
				AllowInlineSecrets: false,
				SkipRelayChecks:    false,
			})

			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.wantLifetime, opts.ConnMaxLifetime)
			assert.Equal(t, tt.wantJitter, opts.ConnMaxLifetimeJitter)
		})
	}
}

// A connection without sentinel keeps the go-redis default: no lifetime.
func TestOptions_NoSentinel_NoLifetime(t *testing.T) {
	t.Parallel()

	opts, err := redisdial.Options(redisConn(t, `addresses: ["a:1"]`).Redis, bootstrap.LoadOptions{
		LookupEnv:          nil,
		ReadFile:           nil,
		AllowInlineSecrets: false,
		SkipRelayChecks:    false,
	})
	require.NoError(t, err)
	assert.Zero(t, opts.ConnMaxLifetime)
}

const (
	oneAddress      = `addresses: ["a:1"]`
	passwordSetting = "password"
)

// ResolvePasswords reads both passwords; with sentinels the client logs in with those values and sets no function
// that reads the secret again.
func TestResolvePasswords(t *testing.T) {
	t.Parallel()

	doc := "version: 2\nconnections:\n  c:\n    type: redis\n    password: {fromEnv: DATA}\n" +
		"    sentinel: {masterName: mymaster, addresses: [\"s1:26379\"], password: {fromEnv: SENTINEL}}\n"
	secrets := bootstrap.LoadOptions{
		LookupEnv:          sentinelSecrets,
		ReadFile:           nil,
		AllowInlineSecrets: false,
		SkipRelayChecks:    false,
	}

	cfg, err := bootstrap.Parse([]byte(doc), nil, secrets)
	require.NoError(t, err)

	conn := cfg.Connections["c"]

	passwords, err := redisdial.ResolvePasswords(conn.Redis, secrets)
	require.NoError(t, err)
	assert.Equal(t, "data-secret", passwords.Password.Reveal())
	assert.Equal(t, "sentinel-secret", passwords.Sentinel.Reveal())

	client, err := redisdial.NewClient(conn.Redis, secrets, tracing.Providers{})
	require.NoError(t, err)

	failover, ok := client.UniversalClient.(*redis.Client)
	require.True(t, ok)

	opts := failover.Options()
	assert.Equal(t, "data-secret", opts.Password)
	assert.Nil(t, opts.CredentialsProviderContext, "with sentinels the passwords stay as they were read")
	require.NoError(t, client.Close())
}

// A password that the connection names and that cannot be read is an error that names the setting.
func TestResolvePasswords_Unset(t *testing.T) {
	t.Parallel()

	none := bootstrap.LoadOptions{
		LookupEnv:          func(name string) (string, bool) { return "", name == "BLANK" },
		ReadFile:           nil,
		AllowInlineSecrets: false,
		SkipRelayChecks:    false,
	}
	tests := map[string]struct {
		body    string
		wantErr string
	}{
		"server password": {body: oneAddress + `, password: {fromEnv: NOPE}`, wantErr: passwordSetting},
		"sentinel password": {
			body:    `sentinel: {masterName: m, addresses: ["s:1"], password: {fromEnv: NOPE}}`,
			wantErr: "sentinel.password",
		},
		"none named": {body: oneAddress},
		"blank password": {
			body:    oneAddress + `, password: {fromEnv: BLANK}`,
			wantErr: "password: secret cannot be resolved: the value is empty",
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			passwords, err := redisdial.ResolvePasswords(redisConn(t, tt.body).Redis, none)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)
			assert.Empty(t, passwords.Password.Reveal())
			assert.Empty(t, passwords.Sentinel.Reveal())
		})
	}
}
