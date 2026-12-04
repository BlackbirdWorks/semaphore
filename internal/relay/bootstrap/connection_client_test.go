package bootstrap_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
)

// The client section of a valkey and a redis connection is a mapping that the loader carries as written: the client
// adapter decodes it against the options of its library. The loader refuses what is no mapping and any other kind of
// connection that has a client section.
func TestConnectionClientSection(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantClient map[string]any
		wantErr    error
		name       string
		doc        string
		wantPath   string
		redis      bool
	}{
		{
			name:       "valkey",
			doc:        "  v: {type: valkey, addresses: [\"h:1\"], client: {maxFlushDelay: 20us, selectDB: 2}}\n",
			wantClient: map[string]any{"maxFlushDelay": "20us", "selectDB": 2},
		},
		{
			name: "redis", doc: "  v: {type: redis, addresses: [\"h:1\"], client: {minIdleConns: 2, readOnly: true}}\n",
			wantClient: map[string]any{"minIdleConns": 2, "readOnly": true}, redis: true,
		},
		{name: "no client", doc: "  v: {type: valkey, addresses: [\"h:1\"]}\n"},
		{
			name: "a list", doc: "  v: {type: valkey, addresses: [\"h:1\"], client: [a]}\n",
			wantErr: bootstrap.ErrSyntax, wantPath: "connections.v.client",
		},
		{
			name: "a key twice", doc: "  v: {type: redis, addresses: [\"h:1\"], client: {a: 1, a: 2}}\n",
			wantErr: bootstrap.ErrDuplicateName, wantPath: "connections.v.client.a",
		},
		{
			name: "another kind", doc: "  v: {type: file, path: /x, client: {a: 1}}\n",
			wantErr: bootstrap.ErrUnknownKey, wantPath: "connections.v.client",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg, err := bootstrap.Parse([]byte("version: 2\nconnections:\n"+tt.doc), nil, bootstrap.LoadOptions{})
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)

				var got *bootstrap.Error

				require.ErrorAs(t, err, &got)
				assert.Equal(t, tt.wantPath, got.Path)

				return
			}

			require.NoError(t, err)

			conn := cfg.Connections["v"]
			if tt.redis {
				assert.Equal(t, tt.wantClient, conn.Redis.Client)

				return
			}

			assert.Equal(t, tt.wantClient, conn.Valkey.Client)
		})
	}
}
