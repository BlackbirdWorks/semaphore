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
			doc: valkeyDocHead + "    maxRequestsPerSecond: 4\n    retry: {}\n    timeouts: {connect: 2s, io: 3s}\n" +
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
			doc: valkeyDocHead + "    pipelining: auto\n    blockingPipeline: 4\n    retry: {attempts: 2}\n" +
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

			cfg, err := bootstrap.Parse([]byte(tt.doc), nil, bootstrap.LoadOptions{
				LookupEnv:          nil,
				ReadFile:           nil,
				AllowInlineSecrets: false,
				SkipRelayChecks:    false,
			})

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

	cfg, err := bootstrap.Parse([]byte(valkeyDocHead+"    maxRequestsPerSecond: 7\n"), nil, bootstrap.LoadOptions{
		LookupEnv:          nil,
		ReadFile:           nil,
		AllowInlineSecrets: false,
		SkipRelayChecks:    false,
	})
	require.NoError(t, err)

	conn := cfg.Connections["v"]
	assert.Equal(t, 7, conn.MaxRequestsPerSecond())
	assert.Equal(t, bootstrap.TypeValkey, conn.Type())
}

// The retry block of a valkey or redis connection takes an attempts count from 0 to 10 and a backoff up to 10s. A value
// outside the bounds, of the wrong type, the old boolean form, the old readRetry key or a key that is not known is
// refused, and so is the block on a connection kind that has no use for it.
func TestConnection_Retry(t *testing.T) {
	t.Parallel()

	const (
		pathRetry    = "connections.c.retry"
		pathAttempts = pathRetry + ".attempts"
		blockForm    = "write retry: {}"
		valkey       = "version: 2\nconnections:\n  c:\n    type: valkey\n    addresses: [\"cache.example.com:6379\"]\n"
		redis        = "version: 2\nconnections:\n  c:\n    type: redis\n    addresses: [\"cache.example.com:6379\"]\n"
		asJSON       = `{"version": 2, "connections": {"c": {"type": "valkey", "addresses": ["a:6379"], ` +
			`"retry": {"attempts": 4, "backoff": "2s"}}}}`
	)

	tests := []struct {
		wantErr     error
		wantRetry   *bootstrap.StoreRetry
		name        string
		doc         string
		wantPath    string
		wantMessage string
		wantNetwork bool
	}{
		{name: "valkey, absent", doc: valkey},
		{
			name: "valkey, empty block", doc: valkey + "    retry: {}\n",
			wantRetry: &bootstrap.StoreRetry{}, wantNetwork: true,
		},
		{
			name: "valkey, both", doc: valkey + "    retry: {attempts: 5, backoff: 250ms}\n",
			wantRetry:   &bootstrap.StoreRetry{Attempts: new(5), Backoff: new(bootstrap.Duration(250e6))},
			wantNetwork: true,
		},
		{
			name: "valkey, attempts 0 retries nothing", doc: valkey + "    retry: {attempts: 0}\n",
			wantRetry: &bootstrap.StoreRetry{Attempts: new(0)},
		},
		{
			name: "valkey, attempts 1", doc: valkey + "    retry: {attempts: 1}\n",
			wantRetry: &bootstrap.StoreRetry{Attempts: new(1)}, wantNetwork: true,
		},
		{
			name: "valkey, the bounds", doc: valkey + "    retry: {attempts: 10, backoff: 10s}\n",
			wantRetry:   &bootstrap.StoreRetry{Attempts: new(10), Backoff: new(bootstrap.Duration(10e9))},
			wantNetwork: true,
		},
		{
			name: "redis, both", doc: redis + "    retry: {attempts: 2, backoff: 1s}\n",
			wantRetry: &bootstrap.StoreRetry{Attempts: new(2), Backoff: new(bootstrap.Duration(1e9))},
		},
		{
			name: "written as JSON", doc: asJSON,
			wantRetry:   &bootstrap.StoreRetry{Attempts: new(4), Backoff: new(bootstrap.Duration(2e9))},
			wantNetwork: true,
		},
		{
			name: "negative attempts", doc: valkey + "    retry: {attempts: -1}\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: pathAttempts,
		},
		{
			name: "attempts past the bound", doc: valkey + "    retry: {attempts: 11}\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: pathAttempts,
		},
		{
			name: "redis, attempts past the bound", doc: redis + "    retry: {attempts: 11}\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: pathAttempts,
		},
		{
			name: "negative backoff", doc: valkey + "    retry: {backoff: -1s}\n",
			wantErr: bootstrap.ErrInvalidDuration,
		},
		{
			name: "zero backoff written", doc: valkey + "    retry: {backoff: 0s}\n",
			wantErr: bootstrap.ErrInvalidDuration,
		},
		{
			name: "too long a backoff", doc: valkey + "    retry: {backoff: 11s}\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: "connections.c.retry.backoff",
		},
		{name: "attempts as text", doc: valkey + "    retry: {attempts: three}\n", wantErr: bootstrap.ErrInvalidValue},
		{
			name:    "backoff as a bare number",
			doc:     valkey + "    retry: {backoff: 5}\n",
			wantErr: bootstrap.ErrInvalidDuration,
		},
		{name: nameUnknownKey, doc: valkey + "    retry: {retries: 3}\n", wantErr: bootstrap.ErrUnknownKey},
		{name: "null is absent", doc: valkey + "    retry: null\n"},
		{name: "tilde is absent", doc: valkey + "    retry: ~\n"},
		{name: "nothing written is absent", doc: valkey + "    retry:\n"},
		{name: "redis, null is absent", doc: redis + "    retry: null\n"},
		{
			name: "JSON null is absent", wantRetry: nil,
			doc: `{"version": 2, "connections": {"c": {"type": "valkey", "addresses": ["a:6379"], "retry": null}}}`,
		},
		{
			name: "a list", doc: valkey + "    retry: []\n",
			wantErr: bootstrap.ErrSyntax, wantPath: pathRetry, wantMessage: blockForm,
		},
		{
			name: "text", doc: valkey + "    retry: \"yes\"\n",
			wantErr: bootstrap.ErrSyntax, wantPath: pathRetry, wantMessage: blockForm,
		},
		{
			name: "a number", doc: valkey + "    retry: 3\n",
			wantErr: bootstrap.ErrSyntax, wantPath: pathRetry, wantMessage: blockForm,
		},
		{
			name: "attempts as quoted text", doc: valkey + "    retry: {attempts: \"3\"}\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: pathAttempts,
		},
		{
			name: "backoff as the number 0", doc: valkey + "    retry: {backoff: 0}\n",
			wantErr: bootstrap.ErrInvalidDuration,
		},
		{name: "a key of no kind", doc: valkey + "    retry: {unknown: 1}\n", wantErr: bootstrap.ErrUnknownKey},
		{
			name: "the old boolean true", doc: valkey + "    retry: true\n", wantErr: bootstrap.ErrInvalidValue,
			wantPath: pathRetry, wantMessage: "retry is a block now",
		},
		{
			name: "the old boolean false", doc: valkey + "    retry: false\n", wantErr: bootstrap.ErrInvalidValue,
			wantPath: pathRetry, wantMessage: "retry is a block now",
		},
		{
			name:    "the old readRetry key",
			doc:     valkey + "    readRetry: {retry: 1}\n",
			wantErr: bootstrap.ErrUnknownKey,
		},
		{
			name:    "the old readRetry key on redis",
			doc:     redis + "    readRetry: {retry: 1}\n",
			wantErr: bootstrap.ErrUnknownKey,
		},
		{
			name:    "a dynamodb connection has the AWS retry block, with no attempts key",
			doc:     "version: 2\nconnections:\n  c: {type: dynamodb, region: us-east-1, retry: {attempts: 1}}\n",
			wantErr: bootstrap.ErrUnknownKey,
		},
		{
			name:    "an s3 connection has the AWS retry block, with no attempts key",
			doc:     "version: 2\nconnections:\n  c: {type: s3, region: us-east-1, retry: {attempts: 1}}\n",
			wantErr: bootstrap.ErrUnknownKey,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg, err := bootstrap.Parse([]byte(tt.doc), nil, bootstrap.LoadOptions{
				LookupEnv:          nil,
				ReadFile:           nil,
				AllowInlineSecrets: false,
				SkipRelayChecks:    false,
			})

			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)

				if tt.wantPath != "" {
					var perr *bootstrap.Error

					require.ErrorAs(t, err, &perr)
					assert.Equal(t, tt.wantPath, perr.Path)
				}

				if tt.wantMessage != "" {
					assert.Contains(t, err.Error(), tt.wantMessage)
				}

				return
			}

			require.NoError(t, err)

			got := retryOf(cfg.Connections["c"])
			assert.Equal(t, tt.wantRetry, got)

			if conn := cfg.Connections["c"]; conn.Valkey != nil {
				assert.Equal(t, tt.wantNetwork, got.NetworkRetry())
			}
		})
	}
}

// The AWS retry block is a different one, and keeps its own keys.
func TestConnection_AWSRetryUnchanged(t *testing.T) {
	t.Parallel()

	cfg, err := bootstrap.Parse(
		[]byte(
			"version: 2\nconnections:\n  c: {type: s3, region: us-east-1, retry: {maxAttempts: 4, maxBackoff: 5s}}\n",
		),
		nil,
		bootstrap.LoadOptions{
			LookupEnv:          nil,
			ReadFile:           nil,
			AllowInlineSecrets: false,
			SkipRelayChecks:    false,
		},
	)
	require.NoError(t, err)

	got := cfg.Connections["c"].S3.Retry
	require.NotNil(t, got)
	assert.Equal(t, 4, *got.MaxAttempts)
}

// retryOf is the retry block of a valkey or redis connection.
func retryOf(conn bootstrap.Connection) *bootstrap.StoreRetry {
	if conn.Valkey != nil {
		return conn.Valkey.Retry
	}

	return conn.Redis.Retry
}
