package deltaset_test

import (
	"encoding/json/jsontext"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
)

const (
	minute = int64(60_000)
	newDef = "new"
)

// elapsed is an injected elapsed source the test advances.
type elapsed struct {
	now time.Duration
	mu  sync.Mutex
}

func (e *elapsed) read() time.Duration {
	e.mu.Lock()
	defer e.mu.Unlock()

	return e.now
}

func (e *elapsed) advance(d time.Duration) {
	e.mu.Lock()
	defer e.mu.Unlock()

	e.now += d
}

func newSet(t *testing.T, mode deltaset.Mode) (*deltaset.Set, *elapsed) {
	t.Helper()

	clk := &elapsed{}
	set, err := deltaset.New(deltaset.Config{Mode: mode, Elapsed: clk.read})
	require.NoError(t, err)

	return set, clk
}

func item(key string, updated, rev int64, def string) deltaset.Item {
	return deltaset.Item{Key: key, Updated: updated, Rev: rev, Definition: jsontext.Value(def)}
}

func tomb(key string, updated int64) deltaset.Item {
	return deltaset.Item{Key: key, Updated: updated, Deleted: true}
}

func read(items ...deltaset.Item) deltaset.Read {
	return deltaset.Read{Items: items, Authority: deltaset.Primary}
}

func counted(count int, items ...deltaset.Item) deltaset.Read {
	return deltaset.Read{Items: items, Count: count, HasCount: true, Authority: deltaset.Primary}
}

func defs(set *deltaset.Set) map[string]string {
	out := map[string]string{}
	for _, it := range set.Live() {
		out[it.Key] = string(it.Definition)
	}

	return out
}
