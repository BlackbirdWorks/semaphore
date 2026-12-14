package relaycore_test

import (
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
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
			quietTail("    - {connection: src, prefix: flagsets/}\n", ""),
	})
}

// A valkey connection that cannot be built (an unusable CA bundle) stops the start and names the connection.
func TestFlagSourcesValkey_BuildFailureNamesTheConnection(t *testing.T) {
	t.Parallel()

	opts := secretOptions(nil)
	deps := &relaycore.Deps{Secrets: opts}

	doc := "version: 2\nconnections:\n  repo:\n    type: valkey\n    addresses: [\"cache.example.com:6379\"]\n" +
		"    tls: {enable: true, caBundleFile: /etc/ca.pem}\n" +
		quietTail("    - {connection: repo, prefix: flagsets/}\n", "")

	_, err := relaycore.New(t.Context(), parse(t, doc, opts), deps)
	require.Error(t, err)

	buildErr, ok := errors.AsType[*relaycore.BuildError](err)
	require.True(t, ok)
	assert.Equal(t, "connections.repo", buildErr.Path)
	assert.Contains(t, err.Error(), "tls.caBundleFile")
}

// A bad client section of a valkey, redis or mongodb connection stops the start, whichever way the connection is used:
// by a flag source, by segments only, or by nothing at all. The error names the connection and the key.
func TestNew_ClientSectionIsCheckedAtStartForEveryConnection(t *testing.T) {
	t.Parallel()

	const (
		valkeyConn = `{type: valkey, addresses: ["127.0.0.1:1"], client: `
		redisConn  = `{type: redis, addresses: ["127.0.0.1:1"], client: `
		mongoConn  = `{type: mongodb, database: flags, uri: {fromEnv: ` + mongoURIEnv + `}, client: `
		segments   = "segments: {resolver: {callTimeout: 2s}}\n"
	)

	tests := []struct {
		name       string
		connection string
		segments   string
		segFile    bool
	}{
		{name: "valkey, no flag source and no segments section", connection: valkeyConn + `{maxFlushDelayy: 1s}}`},
		{
			name:       "valkey, a segments section and no flag source",
			connection: valkeyConn + `{maxFlushDelayy: 1s}}`,
			segments:   segments,
		},
		{
			name:       "valkey, used by a segments file only",
			connection: valkeyConn + `{maxFlushDelayy: 1s}}`,
			segFile:    true,
		},
		{name: "valkey, a value out of range", connection: valkeyConn + `{ringScaleEachConn: 64}}`},
		{name: "redis, no flag source and no segments section", connection: redisConn + `{minIdleConns: "2"}}`},
		{
			name:       "redis, a segments section and no flag source",
			connection: redisConn + `{minIdleConns: "2"}}`,
			segments:   segments,
		},
		{
			name:       "redis, used by a segments file only",
			connection: redisConn + `{minIdleConns: "2"}}`,
			segFile:    true,
		},
		{name: "redis, a refused key", connection: redisConn + `{readOnly: true}}`},
		{name: "mongodb, no flag source and no segments section", connection: mongoConn + `{maxPoolSize: 9999}}`},
		{
			name:       "mongodb, used by a segments file only",
			connection: mongoConn + `{unknownKey: 1}}`,
			segFile:    true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			opts := secretOptions(map[string]string{mongoURIEnv: closedMongoURI})
			deps := &relaycore.Deps{Secrets: opts}

			var doc string

			if tt.segFile {
				dir := t.TempDir()
				require.NoError(t, os.MkdirAll(filepath.Join(dir, "flags"), 0o750))
				require.NoError(t, os.MkdirAll(filepath.Join(dir, "segments"), 0o750))
				require.NoError(t, os.WriteFile(filepath.Join(dir, "flags", "a.yaml"), flagsYAML(1), 0o600))
				require.NoError(t, os.WriteFile(
					filepath.Join(dir, "segments", "s.yaml"),
					[]byte("apiVersion: semaphore/v1\nkind: Segments\nsegments:\n"+
						"  - name: beta\n    connection: other\n    key: users\n"),
					0o600,
				))

				doc = "version: 2\nconnections:\n  other: " + tt.connection + "\n" +
					"  other2: {type: file, path: " + strconv.Quote(dir) + "}\n" +
					"flags:\n  sources:\n    - {connection: other2, key: flags/a.yaml}\n" +
					"  segments:\n    - {connection: other2, key: segments/s.yaml}\n" +
					"exporters:\n  tracked: {kind: log}\n" +
					segments
			} else {
				doc = "version: 2\nconnections:\n  other: " + tt.connection + "\n" +
					quietTail("    - {connection: other2, prefix: flagsets/}\n", "") + tt.segments
				doc = strings.Replace(
					doc,
					"version: 2\nconnections:\n",
					"version: 2\nconnections:\n  other2: {type: file, path: /tmp}\n",
					1,
				)
			}

			_, err := relaycore.New(t.Context(), parse(t, doc, opts), deps)
			require.Error(t, err)

			buildErr, ok := errors.AsType[*relaycore.BuildError](err)
			require.True(t, ok)
			assert.Equal(t, "connections.other", buildErr.Path)
			assert.Contains(t, err.Error(), "client.")
		})
	}
}

// A flag that holds a NaN, read from a valkey key as TOML text, is refused by its name and the other flags of the file
// serve; a flag set file has no metadata: one that has it is refused whole, as a file with an unknown field, and its
// NaN is never read.
func TestFlagSourcesValkey_NonFiniteNumber(t *testing.T) {
	const goodTOML = "[f.variations]\nv = 1\n[f.defaultRule]\nvariation = \"v\"\n"

	t.Parallel()

	tests := []struct {
		name string
		set  string
		flag string
		// refused is the flags that the flag set must not hold
		refused []string
		// setRefused is a flag set file that is not read: it has no metadata field
		setRefused bool
	}{
		{
			name:    "a flag with a NaN in a variation, in TOML text",
			set:     setFileOne,
			flag:    goodTOML + "[bad.variations]\nv = nan\n[bad.defaultRule]\nvariation = \"v\"\n",
			refused: []string{"bad"},
		},
		{
			name: "a flag with an infinity in its metadata, in TOML text",
			set:  setFileOne,
			flag: goodTOML + "[bad.variations]\nv = 1\n[bad.defaultRule]\nvariation = \"v\"\n" +
				"[bad.metadata]\nm = -inf\n",
			refused: []string{"bad"},
		},
		{
			name:       "a NaN in the metadata of the flag set file",
			setRefused: true,
			set:        "name: one\napiKeys: [key-one]\nmetadata: {m: .nan}\nflags:\n  - {key: flags/a.toml}\n",
			flag:       goodTOML,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			stub := dialtest.StartStub(t, nil, nil)
			stub.Put("flags/a.toml", tt.flag)
			stub.Put("flagsets/one.yaml", strings.ReplaceAll(tt.set, "flags/a.yaml", "flags/a.toml"))

			store := &flagStore{
				env:    map[string]string{},
				put:    func(key string, data []byte) { stub.Put(key, string(data)) },
				remove: stub.Delete,
				doc: "version: 2\nconnections:\n  src:\n    type: valkey\n    addresses: [\"" + stub.Address() + "\"]\n" +
					quietTail(
						"    - {connection: src, prefix: flagsets/}\n",
						"",
					),
			}

			harness := startFlags(t, store.doc, secretOptions(store.env), store)
			harness.awaitGeneration(t, 1)

			if tt.setRefused {
				invalid := harness.core.Status().FlagSources.Data.Invalid
				require.Len(t, invalid, 1)
				assert.Equal(t, "not a flag set file: line 3: unknown field", invalid[0].Reason)
				harness.wantServes(t, keyOne, flagruntime.RouteUnknown, nil)

				return
			}

			harness.wantServes(t, keyOne, flagruntime.RouteFlagSet, 1)

			set := harness.core.Holder().Load().FlagSets["one"]
			require.NotNil(t, set)

			for _, name := range tt.refused {
				assert.NotContains(t, set.Flags, name)
			}

			assert.Contains(t, set.Flags, flagName)
		})
	}
}
