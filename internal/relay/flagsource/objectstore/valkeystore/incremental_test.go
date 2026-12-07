package valkeystore_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/keysync"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/valkeystore"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/dialtest"
)

const valA = `{"v":1}`

func TestStore_Incremental_Cluster(t *testing.T) {
	t.Parallel()

	cluster := dialtest.StartCluster(t, 3)
	node := cluster.Nodes()[0]
	setKey := keysync.SetKey(prefixGOFF)

	for i := range 12 {
		key := prefixGOFF + "f" + pad(i)
		cluster.Put(key, valA)
		node.PutMember(setKey, key, int64(1000+i))
	}

	node.SetTime(10_000)
	cluster.Nodes()[1].SetTime(10_000)
	cluster.Nodes()[2].SetTime(10_000)

	store := storeWith(t, cluster.Addresses(), func(o *valkey.ClientOption) { o.ForceSingleClient = false },
		func(cfg *valkeystore.Config) {
			cfg.FlagFiles = []valkeystore.FlagFile{{Key: goffKey, Prefix: prefixGOFF}}
		})

	first, err := read(t.Context(), store, goffKey, "")
	require.NoError(t, err)

	second, err := read(t.Context(), store, goffKey, first.ETag)
	require.ErrorIs(t, err, objectstore.ErrNotModified)
	assert.Empty(t, second.Bytes)

	gone := prefixGOFF + "f" + pad(3)
	cluster.Delete(gone)
	node.DropMember(setKey, gone)

	third, err := read(t.Context(), store, goffKey, first.ETag)
	require.NoError(t, err)
	assert.NotContains(t, string(third.Bytes), `"f0003"`, "a delete is seen by the count")
	assert.Contains(t, string(third.Bytes), `"f0004"`)

	for _, one := range store.Stats() {
		assert.Equal(t, 1, one.Stats.DeltaPasses)
		assert.Equal(t, 1, one.Stats.CountMismatches)
	}
}
