package valkeydial_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/valkeydial"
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

// A sentinel connection becomes the valkey-go options of a sentinel client: the master set, the sentinels as the
// initial addresses, the login of the sentinels and the one of the master apart, the database, the TLS setting and the
// connect timeout for both, a periodic check of the master, and no replica reads.
func TestClientOption_Sentinel(t *testing.T) {
	t.Parallel()

	doc := "version: 2\nconnections:\n  c:\n    type: valkey\n    db: 3\n    username: data-user\n" +
		"    password: {fromEnv: DATA}\n" +
		"    tls: {enable: true, serverName: valkey.internal}\n    timeouts: {connect: 3s}\n" +
		"    sentinel: {masterName: mymaster, addresses: [\"s1:26379\", \"s2:26379\"], username: sentinel-user, " +
		"password: {fromEnv: SENTINEL}}\n"
	secrets := bootstrap.LoadOptions{LookupEnv: sentinelSecrets}

	cfg, err := bootstrap.Parse([]byte(doc), nil, secrets)
	require.NoError(t, err)

	conn := cfg.Connections["c"]
	opt, _, err := valkeydial.ClientOption(conn.Valkey, secrets)
	require.NoError(t, err)

	assert.Equal(t, []string{"s1:26379", "s2:26379"}, opt.InitAddress, "the addresses are the sentinels")
	assert.Equal(t, "mymaster", opt.Sentinel.MasterSet)
	assert.Equal(t, "sentinel-user", opt.Sentinel.Username)
	assert.Equal(t, "sentinel-secret", opt.Sentinel.Password)
	assert.Equal(t, "data-user", opt.Username)
	assert.Equal(t, "data-secret", opt.Password)
	assert.Equal(t, 3, opt.SelectDB)
	require.NotNil(t, opt.TLSConfig)
	require.NotNil(t, opt.Sentinel.TLSConfig)
	assert.Equal(t, "valkey.internal", opt.Sentinel.TLSConfig.ServerName)
	assert.Equal(t, 3*time.Second, opt.Sentinel.Dialer.Timeout)
	assert.Equal(t, 3*time.Second, opt.Dialer.Timeout)
	assert.Positive(t, opt.Sentinel.TopologyRefreshInterval, "a missed switch event is found by the periodic check")
	assert.False(t, opt.ReplicaOnly, "reads go to the master")
	assert.Nil(t, opt.SendToReplicas, "reads go to the master")
}

// A sentinel password that cannot be resolved stops the dial and names the key, never the value.
func TestClientOption_Sentinel_UnresolvedPassword(t *testing.T) {
	t.Parallel()

	doc := "version: 2\nconnections:\n  c:\n    type: valkey\n" +
		"    sentinel: {masterName: m, addresses: [\"s:1\"], password: {fromEnv: SENTINEL}}\n"

	cfg, err := bootstrap.Parse([]byte(doc), nil, bootstrap.LoadOptions{LookupEnv: sentinelSecrets})
	require.NoError(t, err)

	conn := cfg.Connections["c"]
	_, _, err = valkeydial.ClientOption(conn.Valkey, noSecrets())
	require.ErrorContains(t, err, "sentinel.password")
}

// noSecrets resolves no variable.
func noSecrets() bootstrap.LoadOptions {
	return bootstrap.LoadOptions{LookupEnv: func(string) (string, bool) { return "", false }}
}
