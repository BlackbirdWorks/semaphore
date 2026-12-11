//go:build docker

package segment_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/cmd/cli/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/redisadmin"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/valkeyadmin"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/adapters/redisstore"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/adapters/valkeystore"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

// TestDocker_write runs the rows of the write commands against a real Valkey and a real Redis: the keys layout import,
// the diff on both layouts, the dry run that writes nothing, add, remove and bump, and the metadata that they agree on.
func TestDocker_write(t *testing.T) {
	t.Parallel()

	runWriteCases(t, "valkey", func(t *testing.T) connectFunc {
		t.Helper()

		srv := segmenttest.StartServer(t, segmenttest.ValkeyImage)

		return func() *segment.Backend {
			client, err := valkey.NewClient(srv.ValkeyOption())
			require.NoError(t, err)

			seg, err := valkeystore.New(client)
			require.NoError(t, err)

			return &segment.Backend{Admin: valkeyadmin.New(client), Segments: seg}
		}
	})

	runWriteCases(t, "redis", func(t *testing.T) connectFunc {
		t.Helper()

		srv := segmenttest.StartServer(t, segmenttest.RedisImage)

		return func() *segment.Backend {
			client := redis.NewUniversalClient(srv.RedisOptions())

			seg, err := redisstore.New(client)
			require.NoError(t, err)

			return &segment.Backend{Admin: redisadmin.New(client), Segments: seg}
		}
	})
}

// TestDocker_swapRecordsTheMetadata: the atomic swap records the metadata on a real Valkey and a real Redis, and the
// identical diff import after it writes nothing.
func TestDocker_swapRecordsTheMetadata(t *testing.T) {
	t.Parallel()

	t.Run("valkey", func(t *testing.T) {
		t.Parallel()

		srv := segmenttest.StartServer(t, segmenttest.ValkeyImage)

		assertSwapRecords(t, func() *segment.Backend {
			client, err := valkey.NewClient(srv.ValkeyOption())
			require.NoError(t, err)

			seg, err := valkeystore.New(client)
			require.NoError(t, err)

			return &segment.Backend{Admin: valkeyadmin.New(client), Segments: seg}
		})
	})

	t.Run("redis", func(t *testing.T) {
		t.Parallel()

		srv := segmenttest.StartServer(t, segmenttest.RedisImage)

		assertSwapRecords(t, func() *segment.Backend {
			client := redis.NewUniversalClient(srv.RedisOptions())

			seg, err := redisstore.New(client)
			require.NoError(t, err)

			return &segment.Backend{Admin: redisadmin.New(client), Segments: seg}
		})
	})
}

// hookStore runs a step when the writer of the record takes its lock: the swap has released the lock of the import and
// has not recorded yet, which is when another writer can come in.
type hookStore struct {
	store.Store

	between func()
	armed   bool
}

func (h *hookStore) SetPending(ctx context.Context, lease *store.Lease, key, id string) (string, error) {
	h.armed = true

	previous, err := h.Store.SetPending(ctx, lease, key, id)
	if err != nil {
		return "", fmt.Errorf("set pending: %w", err)
	}

	return previous, nil
}

func (h *hookStore) Lock(ctx context.Context, ref *store.Ref, token string, ttl time.Duration) (bool, error) {
	if h.armed {
		h.armed = false
		h.between()
	}

	held, err := h.Store.Lock(ctx, ref, token, ttl)
	if err != nil {
		return false, fmt.Errorf("lock: %w", err)
	}

	return held, nil
}

// TestDocker_swapWithABumpBetweenReleaseAndRecord: on a real Valkey and a real Redis, another writer bumps the segment
// after the swap released its lock and before its record. The bump ends the mark and announces the swapped members; the
// record then finds its mark gone and writes nothing: no mark is left, the metadata counts the new members, and the
// signal after the last member change is there.
func TestDocker_swapWithABumpBetweenReleaseAndRecord(t *testing.T) {
	t.Parallel()

	run := func(t *testing.T, connect connectFunc) {
		t.Helper()

		big := "a\nb\nc\nd\ne\n"

		require.NoError(t, runOn(t, connect, idsAB, cmdArgs(cmdImport, segSnap, flagFrom, "-", flagDiff)...).err)

		signalOf := func() string {
			back := connect()
			t.Cleanup(back.Admin.Close)

			value, _, err := back.Segments.Value(t.Context(), snapVers)
			require.NoError(t, err)

			return value
		}

		before := signalOf()

		hooked := func() *segment.Backend {
			back := connect()
			hook := &hookStore{Store: back.Segments}
			hook.between = func() {
				assert.NoError(t, runOn(t, connect, "", cmdArgs(cmdBump, segSnap)...).err)
			}
			back.Segments = hook

			return back
		}

		swap := runOn(t, hooked, big, cmdArgs(cmdImport, segSnap, flagFrom, "-")...)
		require.NoError(t, swap.err)
		assert.Contains(t, swap.stdout, wantSwapped)

		stat := runOn(t, connect, "", cmdArgs(cmdStat, segSnap)...)
		require.NoError(t, stat.err)
		assert.Contains(t, stat.stdout, "members: 5\n")
		assert.Contains(t, stat.stdout, "meta members: 5\n")
		assert.Contains(t, stat.stdout, "meta version: 2\n", "the bump counted once and the record wrote nothing")
		assert.NotContains(t, stat.stdout, "meta pending")
		assert.NotEmpty(t, signalOf())
		assert.NotEqual(t, before, signalOf(), "the version key moved after the member change")
	}

	t.Run("valkey", func(t *testing.T) {
		t.Parallel()

		srv := segmenttest.StartServer(t, segmenttest.ValkeyImage)

		run(t, func() *segment.Backend {
			client, err := valkey.NewClient(srv.ValkeyOption())
			require.NoError(t, err)

			seg, err := valkeystore.New(client)
			require.NoError(t, err)

			return &segment.Backend{Admin: valkeyadmin.New(client), Segments: seg}
		})
	})

	t.Run("redis", func(t *testing.T) {
		t.Parallel()

		srv := segmenttest.StartServer(t, segmenttest.RedisImage)

		run(t, func() *segment.Backend {
			client := redis.NewUniversalClient(srv.RedisOptions())

			seg, err := redisstore.New(client)
			require.NoError(t, err)

			return &segment.Backend{Admin: redisadmin.New(client), Segments: seg}
		})
	})
}
