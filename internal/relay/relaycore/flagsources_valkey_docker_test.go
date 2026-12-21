//go:build docker

package relaycore_test

import (
	"context"
	"testing"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	testcontainerredis "github.com/testcontainers/testcontainers-go/modules/redis"
)

// The path of a user through the real bootstrap file with a connection of type valkey, against a real Valkey 8: the
// flag set files and flag files are keys, a change is live after one poll, a removed key is gone.
func TestFlagSourcesValkey_Docker(t *testing.T) {
	t.Parallel()

	container, err := testcontainerredis.Run(t.Context(), "docker.io/valkey/valkey:8-alpine")
	testcontainers.CleanupContainer(t, container)
	require.NoError(t, err)

	address, err := container.Endpoint(t.Context(), "")
	require.NoError(t, err)

	admin := redis.NewClient(&redis.Options{Addr: address, DisableIdentity: true})

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = admin.Close() })

	runFlags(t, &flagStore{
		env: map[string]string{},
		put: func(key string, data []byte) {
			require.NoError(t, admin.Set(context.Background(), key, data, 0).Err())
		},
		remove: func(key string) {
			require.NoError(t, admin.Del(context.Background(), key).Err())
		},
		doc: "version: 2\nconnections:\n  src:\n    type: valkey\n    addresses: [\"" + address + "\"]\n" +
			quietTail("    - {connection: src, prefix: flagsets/}\n", ""),
	})
}
