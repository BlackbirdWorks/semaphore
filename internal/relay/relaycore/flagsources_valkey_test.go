package relaycore_test

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/relaycore"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/dialtest"
)

const valkeyPasswordEnv = "VALKEY_FLAGS_PASSWORD"

// The core on a valkey connection: the flag set files and flag files are string keys, read with the login of the
// connection, behind the request limit, as for a redis connection.
func TestFlagSourcesValkey(t *testing.T) {
	t.Parallel()

	stub := dialtest.StartStub(t, nil, nil)
	stub.RequireAuth("reader", "PLANTED-VALKEY-PW")

	runFlags(t, &flagStore{
		env: map[string]string{valkeyPasswordEnv: "PLANTED-VALKEY-PW"},
		put: func(key string, data []byte) { stub.Put(key, string(data)) }, remove: stub.Delete,
		doc: "version: 2\nconnections:\n  src:\n    type: valkey\n    addresses: [\"" + stub.Address() + "\"]\n" +
			"    username: reader\n    password: {fromEnv: " + valkeyPasswordEnv + "}\n    maxRequestsPerSecond: 1000\n" +
			flagTail("    - {connection: src, prefix: flagsets/}\n", ""),
	})
}

// A valkey connection that cannot be built (an unusable CA bundle) stops the start and names the connection.
func TestFlagSourcesValkey_BuildFailureNamesTheConnection(t *testing.T) {
	t.Parallel()

	hookURL, _ := hookServer(t)
	opts := secretOptions(map[string]string{hookEnv: hookURL})
	deps, _ := newDeps(t, opts)

	doc := "version: 2\nconnections:\n  repo:\n    type: valkey\n    addresses: [\"cache.example.com:6379\"]\n" +
		"    tls: {enable: true, caBundleFile: /etc/ca.pem}\n" + flagTail("    - {connection: repo, prefix: flagsets/}\n", "")

	_, err := relaycore.New(t.Context(), parse(t, doc, opts), deps)
	require.Error(t, err)

	buildErr, ok := errors.AsType[*relaycore.BuildError](err)
	require.True(t, ok)
	assert.Equal(t, "connections.repo", buildErr.Path)
	assert.Contains(t, err.Error(), "tls.caBundleFile")
}
