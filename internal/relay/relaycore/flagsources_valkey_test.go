package relaycore_test

import (
	"errors"
	"strings"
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

// A bad client section of a valkey or redis connection stops the start, whichever way the connection is used: by a flag
// source, by segments only, or by nothing at all. The error names the connection and the key.
func TestNew_ClientSectionIsCheckedAtStartForEveryConnection(t *testing.T) {
	t.Parallel()

	const (
		valkeyConn = `{type: valkey, addresses: ["127.0.0.1:1"], client: `
		redisConn  = `{type: redis, addresses: ["127.0.0.1:1"], client: `
		segments   = "segments: {resolver: {callTimeout: 2s}}\n"
	)

	tests := []struct {
		name       string
		connection string
		segments   string
	}{
		{name: "valkey, no flag source and no segments section", connection: valkeyConn + `{maxFlushDelayy: 1s}}`},
		{
			name:       "valkey, a segments section and no flag source",
			connection: valkeyConn + `{maxFlushDelayy: 1s}}`,
			segments:   segments,
		},
		{name: "valkey, a value out of range", connection: valkeyConn + `{ringScaleEachConn: 64}}`},
		{name: "redis, no flag source and no segments section", connection: redisConn + `{minIdleConns: "2"}}`},
		{
			name:       "redis, a segments section and no flag source",
			connection: redisConn + `{minIdleConns: "2"}}`,
			segments:   segments,
		},
		{name: "redis, a refused key", connection: redisConn + `{readOnly: true}}`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			hookURL, _ := hookServer(t)
			opts := secretOptions(map[string]string{hookEnv: hookURL})
			deps, _ := newDeps(t, opts)

			doc := "version: 2\nconnections:\n  other: " + tt.connection + "\n" +
				flagTail("    - {connection: other2, prefix: flagsets/}\n", "") + tt.segments
			doc = strings.Replace(
				doc,
				"version: 2\nconnections:\n",
				"version: 2\nconnections:\n  other2: {type: file, path: /tmp}\n",
				1,
			)

			_, err := relaycore.New(t.Context(), parse(t, doc, opts), deps)
			require.Error(t, err)

			buildErr, ok := errors.AsType[*relaycore.BuildError](err)
			require.True(t, ok)
			assert.Equal(t, "connections.other", buildErr.Path)
			assert.Contains(t, err.Error(), "client.")
		})
	}
}
