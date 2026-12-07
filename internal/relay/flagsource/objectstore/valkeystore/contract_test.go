package valkeystore_test

import (
	"testing"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storetest/keysynctest"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/valkeystore"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/dialtest"
)

// factory makes a store over the stub for the suites of keysynctest.
func factory(
	t *testing.T, stub *dialtest.Stub, timing deltaset.Config, files []keysynctest.FlagFile,
) keysynctest.Store {
	t.Helper()

	store := storeOn(t, stub.Address(), nil, func(c *valkeystore.Config) {
		for _, file := range files {
			c.FlagFiles = append(c.FlagFiles, valkeystore.FlagFile{Key: file.Key, Prefix: file.Prefix})
		}

		c.Timing = timing
	})

	return keysynctest.Wrap(store, store.Stats, store.Retain)
}

func TestStore_DeltaContract(t *testing.T) {
	t.Parallel()

	keysynctest.RunContract(t, factory)
}

func TestStore_Incremental(t *testing.T) {
	t.Parallel()

	keysynctest.RunScenarios(t, factory)
}
