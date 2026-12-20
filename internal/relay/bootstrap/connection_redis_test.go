package bootstrap_test

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
)

const (
	pathFlagFileKey  = "connections.r.flagFiles[0].key"
	pathFlagFileKey2 = "connections.r.flagFiles[1].key"
	redisDocHead     = "version: 2\nconnections:\n  r:\n    type: redis\n    addresses: [\"cache.example.com:6379\"]\n"
	redisSets        = "flagSets:\n  sources:\n"
)

// The flag source settings of a redis connection: the request limit, the virtual flag files, and the sources that name
// the connection.
func TestRedisConnection_FlagSource(t *testing.T) {
	t.Parallel()

	long := strings.Repeat("a", 1025)

	tests := []struct {
		name     string
		doc      string
		wantErr  error
		wantPath string
	}{
		{name: "a prefix", doc: redisDocHead + redisSets + "    - {connection: r, prefix: flagsets/}\n"},
		{name: "a key", doc: redisDocHead + redisSets + "    - {connection: r, key: flagsets/a.yaml}\n"},
		{name: "the whole database", doc: redisDocHead + redisSets + "    - {connection: r}\n"},
		{
			name: "every setting for flags",
			doc: redisDocHead + "    maxRequestsPerSecond: 4\n    flagFiles:\n      - {key: goff.json, prefix: \"goff:\"}\n" +
				"      - {key: dir/all.json}\n" +
				"flags:\n  sources:\n    - {connection: r, key: goff.json}\n    - {connection: r, prefix: flags/}\n",
		},
		{
			name:    "a key and a prefix",
			doc:     redisDocHead + redisSets + "    - {connection: r, key: a.yaml, prefix: p/}\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: "flagSets.sources[0]",
		},
		{
			name:    "a key that is no flag set file",
			doc:     redisDocHead + redisSets + "    - {connection: r, key: flags}\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: pathSourceKey,
		},
		{
			name:    "a key that climbs out",
			doc:     redisDocHead + redisSets + "    - {connection: r, key: ../a.yaml}\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: pathSourceKey,
		},
		{
			name:    "a key with a control character",
			doc:     redisDocHead + redisSets + "    - {connection: r, key: \"a\\nb.yaml\"}\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: pathSourceKey,
		},
		{
			name:    "a key that is too long",
			doc:     redisDocHead + redisSets + "    - {connection: r, key: " + strings.Repeat("a", 1100) + ".yaml}\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: pathSourceKey,
		},
		{
			name:    "a prefix with a control character",
			doc:     redisDocHead + redisSets + "    - {connection: r, prefix: \"a\\nb/\"}\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: ghPathPrefix,
		},
		{
			name: "a default flag key with a control character",
			doc: redisDocHead + redisSets + "    - {connection: r, prefix: s/}\n" +
				"flags:\n  sources:\n    - {connection: r, key: \"a\\nb.yaml\"}\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: "flags.sources[0].key",
		},
		{
			name: "a default flag prefix that is too long",
			doc: redisDocHead + redisSets + "    - {connection: r, prefix: s/}\n" +
				"flags:\n  sources:\n    - {connection: r, prefix: " + strings.Repeat("a", 1100) + "}\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: bbPathFlagsPrefix,
		},
		{
			name:    "a flag file with no key",
			doc:     redisDocHead + "    flagFiles: [{prefix: \"a:\"}]\n",
			wantErr: bootstrap.ErrMissingValue, wantPath: pathFlagFileKey,
		},
		{
			name:    "a flag file that is not json",
			doc:     redisDocHead + "    flagFiles: [{key: goff.yaml, prefix: \"a:\"}]\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: pathFlagFileKey,
		},
		{
			name:    "a flag file key that is not clean",
			doc:     redisDocHead + "    flagFiles: [{key: \"/goff.json\"}]\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: pathFlagFileKey,
		},
		{
			name:    "two flag files with one key",
			doc:     redisDocHead + "    flagFiles: [{key: g.json, prefix: \"a:\"}, {key: g.json, prefix: \"b:\"}]\n",
			wantErr: bootstrap.ErrDuplicateKey, wantPath: pathFlagFileKey2,
		},
		{
			name:    "a prefix with a control character",
			doc:     redisDocHead + "    flagFiles: [{key: g.json, prefix: \"a\\nb\"}]\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: "connections.r.flagFiles[0].prefix",
		},
		{
			name:    "a prefix that is too long",
			doc:     redisDocHead + "    flagFiles: [{key: g.json, prefix: " + long + "}]\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: "connections.r.flagFiles[0].prefix",
		},
		{
			name: "a connection of another type takes no key",
			doc: "version: 2\nconnections:\n  f: {type: file, path: /tmp}\n" + redisSets +
				"    - {connection: f, key: a.yaml}\n",
			wantErr:  bootstrap.ErrNotAllowed,
			wantPath: pathSourceKey,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, err := bootstrap.Parse([]byte(tt.doc), nil, bootstrap.LoadOptions{
				LookupEnv:          nil,
				ReadFile:           nil,
				AllowInlineSecrets: false,
				SkipRelayChecks:    false,
			})

			if tt.wantErr == nil {
				require.NoError(t, err)

				return
			}

			require.ErrorIs(t, err, tt.wantErr)

			var perr *bootstrap.Error

			require.ErrorAs(t, err, &perr)
			assert.Equal(t, tt.wantPath, perr.Path)
		})
	}
}

// The settings that the flag source reads are the ones the segment store reads, and the request limit and the flag
// files are kept.
func TestRedisConnection_Settings(t *testing.T) {
	t.Parallel()

	cfg, err := bootstrap.Parse([]byte(redisDocHead+"    maxRequestsPerSecond: 7\n    keyPrefix: \"seg:\"\n"+
		"    flagFiles: [{key: goff.json, prefix: \"goff:\"}]\n"+redisSets+"    - {connection: r, key: a.yaml}\n"), nil,
		bootstrap.LoadOptions{
			LookupEnv:          nil,
			ReadFile:           nil,
			AllowInlineSecrets: false,
			SkipRelayChecks:    false,
		})
	require.NoError(t, err)

	conn := cfg.Connections["r"]

	assert.Equal(t, bootstrap.TypeRedis, conn.Type())
	assert.Equal(t, 7, conn.MaxRequestsPerSecond())
	assert.False(t, conn.KeyOnly(), "a redis connection lists")
	assert.Equal(t, []bootstrap.RedisFlagFile{{Key: "goff.json", Prefix: "goff:"}}, conn.Redis.FlagFiles)
	assert.Equal(t, "seg:", conn.Redis.KeyPrefix, "the segment settings stay")
	assert.Equal(t, "Connection{redis}", fmt.Sprintf("%v", conn))
}
