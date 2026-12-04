package bootstrap_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
)

const (
	valkeyDocHead = "version: 2\nconnections:\n  v:\n    type: valkey\n    addresses: [\"cache.example.com:6379\"]\n"
	valkeySets    = "flagSets:\n  sources:\n"
)

// A valkey connection is a flag source: the sources and the flags section take it, with its request limit and flag
// files, and the settings of the valkey-go client of the segments that a flag source cannot honour are refused where a
// source names the connection (a segment-only connection keeps them).
func TestValkeyConnection_FlagSource(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		doc      string
		wantErr  error
		wantPath string
	}{
		{name: "a prefix", doc: valkeyDocHead + valkeySets + "    - {connection: v, prefix: flagsets/}\n"},
		{name: "a key", doc: valkeyDocHead + valkeySets + "    - {connection: v, key: flagsets/a.yaml}\n"},
		{
			name: "every setting for flags",
			doc: valkeyDocHead + "    maxRequestsPerSecond: 4\n    retry: true\n    timeouts: {connect: 2s, io: 3s}\n" +
				"    flagFiles:\n      - {key: goff.json, prefix: \"goff:\"}\n" +
				"flags:\n  sources:\n    - {connection: v, key: goff.json}\n    - {connection: v, prefix: flags/}\n",
		},
		{
			name: "segment settings with no flag source",
			doc:  valkeyDocHead + "    pipelining: auto\n    blockingPipeline: 4\n    atomic: false\n    keyPrefix: \"p:\"\n",
		},
		{
			name: "segment settings that a flag source can ignore",
			doc: valkeyDocHead + "    atomic: false\n    keyPrefix: \"p:\"\n    lookupTimeout: 50ms\n" +
				valkeySets + "    - {connection: v, prefix: flagsets/}\n",
		},
		{
			name:    "pipelining auto with a source",
			doc:     valkeyDocHead + "    pipelining: auto\n" + valkeySets + "    - {connection: v, prefix: flagsets/}\n",
			wantErr: bootstrap.ErrNotAllowed, wantPath: "flagSets.sources[0].connection",
		},
		{
			name:    "blockingPipeline with a source",
			doc:     valkeyDocHead + "    blockingPipeline: 8\n" + valkeySets + "    - {connection: v, prefix: flagsets/}\n",
			wantErr: bootstrap.ErrNotAllowed, wantPath: "flagSets.sources[0].connection",
		},
		{
			name: "pipelining auto with a default flag source",
			doc: valkeyDocHead + "    pipelining: auto\n" + valkeySets + "    - {connection: v, prefix: s/}\n" +
				"flags:\n  sources:\n    - {connection: v, key: a.yaml}\n",
			wantErr: bootstrap.ErrNotAllowed, wantPath: "flags.sources[0].connection",
		},
		{
			name:    "a key and a prefix",
			doc:     valkeyDocHead + valkeySets + "    - {connection: v, key: a.yaml, prefix: p/}\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: "flagSets.sources[0]",
		},
		{
			name:    "a flag file that is not json",
			doc:     valkeyDocHead + "    flagFiles: [{key: goff.yaml, prefix: \"a:\"}]\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: "connections.v.flagFiles[0].key",
		},
		{
			name:    "two flag files with one key",
			doc:     valkeyDocHead + "    flagFiles: [{key: g.json, prefix: \"a:\"}, {key: g.json, prefix: \"b:\"}]\n",
			wantErr: bootstrap.ErrDuplicateKey, wantPath: "connections.v.flagFiles[1].key",
		},
		{
			name:    "a key with a control character",
			doc:     valkeyDocHead + valkeySets + "    - {connection: v, key: \"a\\nb.yaml\"}\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: pathSourceKey,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg, err := bootstrap.Parse([]byte(tt.doc), nil, bootstrap.LoadOptions{})

			if tt.wantErr == nil {
				require.NoError(t, err)
				assert.NotNil(t, cfg.Connections["v"].Valkey)

				return
			}

			require.ErrorIs(t, err, tt.wantErr)

			var perr *bootstrap.Error

			require.ErrorAs(t, err, &perr)
			assert.Equal(t, tt.wantPath, perr.Path)
		})
	}
}

// The request limit of a valkey connection is the cap of its flag source.
func TestConnection_MaxRequestsPerSecond_Valkey(t *testing.T) {
	t.Parallel()

	cfg, err := bootstrap.Parse([]byte(valkeyDocHead+"    maxRequestsPerSecond: 7\n"), nil, bootstrap.LoadOptions{})
	require.NoError(t, err)

	conn := cfg.Connections["v"]
	assert.Equal(t, 7, conn.MaxRequestsPerSecond())
	assert.Equal(t, bootstrap.TypeValkey, conn.Type())
}
