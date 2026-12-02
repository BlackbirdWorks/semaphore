package relaycore_test

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/relaycore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/segmentstore/dialtest"
)

const redisPasswordEnv = "REDIS_FLAGS_PASSWORD"

// The core on a redis connection: the flag set files and flag files are string keys, found with SCAN and read with GET,
// behind the request limit, with the login of the connection.
func TestFlagSourcesRedis(t *testing.T) {
	t.Parallel()

	stub := dialtest.StartStub(t, nil, nil)
	stub.RequireAuth("reader", "PLANTED-REDIS-PW")

	runFlags(t, &flagStore{
		env: map[string]string{redisPasswordEnv: "PLANTED-REDIS-PW"},
		put: func(key string, data []byte) { stub.Put(key, string(data)) }, remove: stub.Delete,
		doc: "version: 2\nconnections:\n  src:\n    type: redis\n    addresses: [\"" + stub.Address() + "\"]\n" +
			"    username: reader\n    password: {fromEnv: " + redisPasswordEnv + "}\n    maxRequestsPerSecond: 1000\n" +
			flagTail("    - {connection: src, prefix: flagsets/}\n", ""),
	})
}

// A redis connection that cannot be built (an unusable CA bundle) stops the start and names the connection.
func TestFlagSourcesRedis_BuildFailureNamesTheConnection(t *testing.T) {
	t.Parallel()

	hookURL, _ := hookServer(t)
	opts := secretOptions(map[string]string{hookEnv: hookURL})
	deps, _ := newDeps(t, opts)

	doc := "version: 2\nconnections:\n  repo:\n    type: redis\n    addresses: [\"cache.example.com:6379\"]\n" +
		"    tls: {enable: true, caBundleFile: /etc/ca.pem}\n" + flagTail("    - {connection: repo, prefix: flagsets/}\n", "")

	_, err := relaycore.New(t.Context(), parse(t, doc, opts), deps)
	require.Error(t, err)

	buildErr, ok := errors.AsType[*relaycore.BuildError](err)
	require.True(t, ok)
	assert.Equal(t, "connections.repo", buildErr.Path)
	assert.Contains(t, err.Error(), "tls.caBundleFile")
}

// A redis connection that no flag source names (it serves the segments) builds no flag store, so its settings are not
// read for one.
func TestFlagSourcesRedis_SegmentConnectionBuildsNoStore(t *testing.T) {
	t.Parallel()

	hookURL, _ := hookServer(t)
	opts := secretOptions(map[string]string{hookEnv: hookURL})
	deps, _ := newDeps(t, opts)

	doc := "version: 2\nconnections:\n  seg:\n    type: redis\n    addresses: [\"cache.example.com:6379\"]\n" +
		"    tls: {enable: true, caBundleFile: /etc/ca.pem}\n  files: {type: file, path: " + t.TempDir() + "}\n" +
		flagTail("    - {connection: files, prefix: flagsets/}\n", "")

	core, err := relaycore.New(t.Context(), parse(t, doc, opts), deps)
	require.NoError(t, err)
	assert.NotNil(t, core)
}

// The flags section names a redis connection: the store is built for it, whether it is named by a flag file or by a
// segments file, and a connection that cannot be built is reported by name.
func TestFlagSourcesRedis_FlagsSection(t *testing.T) {
	t.Parallel()

	hookURL, _ := hookServer(t)
	opts := secretOptions(map[string]string{hookEnv: hookURL})

	tests := []struct {
		name     string
		section  string
		wantPath string
	}{
		{name: "a flag file", section: "flags:\n  sources:\n    - {connection: cache, key: shared/flags.yaml}\n"},
		{
			name: "a segments file", section: "flags:\n  sources:\n    - {connection: files, prefix: flags/}\n" +
				"  segments:\n    - {connection: cache, key: shared/segments.yaml}\n",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			deps, _ := newDeps(t, opts)
			stub := dialtest.StartStub(t, nil, nil)

			doc := "version: 2\nconnections:\n  cache:\n    type: redis\n    addresses: [\"" + stub.Address() + "\"]\n" +
				"  files: {type: file, path: " + t.TempDir() + "}\n" +
				flagTail(
					"    - {connection: files, prefix: flagsets/}\n",
					"",
				) + tt.section

			core, err := relaycore.New(t.Context(), parse(t, doc, opts), deps)
			require.NoError(t, err)
			assert.NotNil(t, core)
		})
	}

	t.Run("a connection that cannot be built", func(t *testing.T) {
		t.Parallel()

		deps, _ := newDeps(t, opts)

		doc := "version: 2\nconnections:\n  cache:\n    type: redis\n    addresses: [\"cache.example.com:6379\"]\n" +
			"    tls: {enable: true, caBundleFile: /etc/ca.pem}\n  files: {type: file, path: " + t.TempDir() + "}\n" +
			flagTail("    - {connection: files, prefix: flagsets/}\n", "") +
			"flags:\n  sources:\n    - {connection: files, prefix: flags/}\n" +
			"  segments:\n    - {connection: cache, key: shared/segments.yaml}\n"

		_, err := relaycore.New(t.Context(), parse(t, doc, opts), deps)

		buildErr, ok := errors.AsType[*relaycore.BuildError](err)
		require.True(t, ok)
		assert.Equal(t, "connections.cache", buildErr.Path)
	})
}
