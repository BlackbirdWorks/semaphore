//go:build bench && docker

package valkeystore_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/valkeystore"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
)

const benchForeign = 1_000_000

// benchFullRead measures one full read of 200 flags in a database that also holds a million other keys. Every
// iteration reads with a store of its own, so each is a full read (a store that has read once reads deltas). The rows
// compare the read through the sorted set with the read of a prefix that has none (the SCAN of the whole database,
// which is what every full read did before the set was the index). The time is reported, nothing is asserted.
func benchFullRead(b *testing.B, indexed bool) {
	b.Helper()

	server := segmenttest.StartServer(b, segmenttest.ValkeyImage)

	admin := adminOn(b, server)

	seedForeign(b, admin, benchForeign)
	seedFlags(b, admin, prefixGOFF, indexed)

	b.ResetTimer()

	for b.Loop() {
		store := realStore(b, server, func(cfg *valkeystore.Config) {
			cfg.FlagFiles = []valkeystore.FlagFile{{Key: goffKey, Prefix: prefixGOFF}}
		})

		_, err := read(context.Background(), store, goffKey, "")
		require.NoError(b, err)
		require.NoError(b, store.Close(context.Background()))
	}
}

func BenchmarkFullRead_Indexed(b *testing.B) { benchFullRead(b, true) }

func BenchmarkFullRead_Scan(b *testing.B) { benchFullRead(b, false) }
