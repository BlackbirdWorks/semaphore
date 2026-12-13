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
// files. The settings of its client (pipelining, blocking pipeline, retry) are the client's, and a flag source takes
// the client as the connection configures it.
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
			name: "client settings with a flag source",
			doc: valkeyDocHead + "    pipelining: auto\n    blockingPipeline: 4\n    retry: true\n" +
				valkeySets + "    - {connection: v, prefix: flagsets/}\n",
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

// The readRetry block of a valkey or redis connection takes a retry count from 0 to 10 and a backoff up to 10s; it sits
// next to the retry flag of the valkey client, which keeps its meaning. A value outside the bounds, of the wrong type
// or a key that is not known is refused.
func TestConnection_ReadRetry(t *testing.T) {
	t.Parallel()

	const (
		pathReadRetry = "connections.c.readRetry.retry"
		valkey        = "version: 2\nconnections:\n  c:\n    type: valkey\n    addresses: [\"cache.example.com:6379\"]\n"
		redis         = "version: 2\nconnections:\n  c:\n    type: redis\n    addresses: [\"cache.example.com:6379\"]\n"
		asJSON        = `{"version": 2, "connections": {"c": {"type": "valkey", "addresses": ["a:6379"], ` +
			`"readRetry": {"retry": 4, "backoff": "2s"}}}}`
	)

	tests := []struct {
		wantErr   error
		wantRetry *int
		name      string
		doc       string
		wantPath  string
		wantPause bootstrap.Duration
	}{
		{
			name: "valkey, both", doc: valkey + "    readRetry: {retry: 5, backoff: 250ms}\n", wantRetry: new(5),
			wantPause: 250e6,
		},
		{name: "valkey, no retry", doc: valkey + "    readRetry: {retry: 0}\n", wantRetry: new(0)},
		{
			name: "valkey, the bounds", doc: valkey + "    readRetry: {retry: 10, backoff: 10s}\n", wantRetry: new(10),
			wantPause: 10e9,
		},
		{
			name:      "valkey, with its own retry flag",
			doc:       valkey + "    retry: true\n    readRetry: {retry: 1}\n",
			wantRetry: new(1),
		},
		{
			name:      "redis, both",
			doc:       redis + "    readRetry: {retry: 2, backoff: 1s}\n",
			wantRetry: new(2),
			wantPause: 1e9,
		},
		{
			name: "negative retry", doc: valkey + "    readRetry: {retry: -1}\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: pathReadRetry,
		},
		{
			name: "too many retries", doc: valkey + "    readRetry: {retry: 11}\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: pathReadRetry,
		},
		{
			name: "negative backoff", doc: valkey + "    readRetry: {backoff: -1s}\n",
			wantErr: bootstrap.ErrInvalidDuration,
		},
		{
			name: "zero backoff written", doc: valkey + "    readRetry: {backoff: 0s}\n",
			wantErr: bootstrap.ErrInvalidDuration,
		},
		{
			name: "too long a backoff", doc: valkey + "    readRetry: {backoff: 11s}\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: "connections.c.readRetry.backoff",
		},
		{
			name:     "redis, too many retries",
			doc:      redis + "    readRetry: {retry: 11}\n",
			wantErr:  bootstrap.ErrInvalidValue,
			wantPath: pathReadRetry,
		},
		{name: "retry as text", doc: valkey + "    readRetry: {retry: three}\n", wantErr: bootstrap.ErrInvalidValue},
		{
			name:    "backoff as a bare number",
			doc:     valkey + "    readRetry: {backoff: 5}\n",
			wantErr: bootstrap.ErrInvalidDuration,
		},
		{name: nameUnknownKey, doc: valkey + "    readRetry: {retries: 3}\n", wantErr: bootstrap.ErrUnknownKey},
		{
			name:    "a dynamodb connection refuses the block",
			doc:     "version: 2\nconnections:\n  c: {type: dynamodb, region: us-east-1, readRetry: {retry: 1}}\n",
			wantErr: bootstrap.ErrUnknownKey,
		},
		{
			name:    "an s3 connection refuses the block",
			doc:     "version: 2\nconnections:\n  c: {type: s3, region: us-east-1, readRetry: {retry: 1}}\n",
			wantErr: bootstrap.ErrUnknownKey,
		},
		{
			name:      "written as JSON",
			doc:       asJSON,
			wantRetry: new(4),
			wantPause: 2e9,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg, err := bootstrap.Parse([]byte(tt.doc), nil, bootstrap.LoadOptions{})

			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)

				if tt.wantPath != "" {
					var perr *bootstrap.Error

					require.ErrorAs(t, err, &perr)
					assert.Equal(t, tt.wantPath, perr.Path)
				}

				return
			}

			require.NoError(t, err)

			conn := cfg.Connections["c"]

			read := readRetryOf(conn)

			if tt.wantRetry == nil && tt.wantPause == 0 {
				return
			}

			require.NotNil(t, read)
			assert.Equal(t, tt.wantRetry, read.Retry)

			if tt.wantPause == 0 {
				assert.Nil(t, read.Backoff)

				return
			}

			require.NotNil(t, read.Backoff)
			assert.Equal(t, tt.wantPause, *read.Backoff)
		})
	}
}

// readRetryOf is the readRetry block of a valkey or redis connection.
func readRetryOf(conn bootstrap.Connection) *bootstrap.ReadRetry {
	if conn.Valkey != nil {
		return conn.Valkey.ReadRetry
	}

	return conn.Redis.ReadRetry
}
