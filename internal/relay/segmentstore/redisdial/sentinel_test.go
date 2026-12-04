package redisdial_test

import (
	"testing"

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
	secrets := bootstrap.LoadOptions{LookupEnv: sentinelSecrets}

	cfg, err := bootstrap.Parse([]byte(doc), nil, secrets)
	require.NoError(t, err)

	conn := cfg.Connections["c"]
	opts, err := redisdial.Options(conn.Redis, secrets)
	require.NoError(t, err)

	assert.Equal(t, "mymaster", opts.MasterName)
	assert.Equal(t, []string{"s1:26379", "s2:26379"}, opts.Addrs, "the addresses are the sentinels")
	assert.Equal(t, "sentinel-user", opts.SentinelUsername)
	assert.Equal(t, "sentinel-secret", opts.SentinelPassword)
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

	cfg, err := bootstrap.Parse([]byte(doc), nil, bootstrap.LoadOptions{LookupEnv: sentinelSecrets})
	require.NoError(t, err)

	conn := cfg.Connections["c"]
	_, err = redisdial.Options(conn.Redis, noSecrets())
	require.ErrorContains(t, err, "sentinel.password")
}

// The client of a sentinel connection is a failover client and is built without a connection.
func TestNewClient_Sentinel(t *testing.T) {
	t.Parallel()

	doc := "version: 2\nconnections:\n  c:\n    type: redis\n    sentinel: {masterName: m, addresses: [\"127.0.0.1:1\"]}\n"
	cfg, err := bootstrap.Parse([]byte(doc), nil, bootstrap.LoadOptions{})
	require.NoError(t, err)

	conn := cfg.Connections["c"]
	client, err := redisdial.NewClient(conn.Redis, bootstrap.LoadOptions{}, tracing.Providers{})
	require.NoError(t, err)
	require.NoError(t, client.Close())
	assert.Nil(t, client.Cluster(), "a failover client is no cluster client")
}

// noSecrets resolves no variable.
func noSecrets() bootstrap.LoadOptions {
	return bootstrap.LoadOptions{LookupEnv: func(string) (string, bool) { return "", false }}
}
