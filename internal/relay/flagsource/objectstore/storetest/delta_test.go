package storetest_test

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storetest"
)

var errDeltaRead = errors.New("the read failed")

type deltaRecord struct {
	definition string
	updated    int64
	rev        int64
	deleted    bool
}

// deltaStore is the data behind the fake adapter: one flag file of records. It survives a restart.
type deltaStore struct {
	records map[string]deltaRecord
	reads   int
	skew    int
}

// read is a full read when since is negative, else the items with an update time at or after since (an item without
// one is in no delta, as in a sparse index).
func (s *deltaStore) read(since int64) []deltaset.Item {
	var out []deltaset.Item

	for key, r := range s.records {
		if since >= 0 && (r.updated == 0 || r.updated < since) {
			continue
		}

		out = append(out, deltaset.Item{
			Key: key, Definition: []byte(r.definition), Updated: r.updated, Rev: r.rev, Deleted: r.deleted,
		})
	}

	s.reads += len(out)

	return out
}

func (s *deltaStore) count() int {
	total := s.skew

	for _, r := range s.records {
		if !r.deleted {
			total++
		}
	}

	return total
}

// deltaAdapter is a minimal adapter: the pass logic every real adapter has, over the fake store.
type deltaAdapter struct {
	store *deltaStore
	set   *deltaset.Set
	flags map[string]string
	mode  deltaset.Mode
	clock time.Duration
	fail  bool
}

func newDeltaAdapter(store *deltaStore, mode deltaset.Mode, clock time.Duration) (*deltaAdapter, error) {
	adapter := &deltaAdapter{store: store, mode: mode, clock: clock, flags: map[string]string{}}

	set, err := deltaset.New(deltaset.Config{Mode: mode, Elapsed: func() time.Duration { return adapter.clock }})
	if err != nil {
		return nil, fmt.Errorf("new set: %w", err)
	}

	adapter.set = set

	return adapter, nil
}

func (a *deltaAdapter) count() int {
	if a.mode == deltaset.CountMode {
		return a.store.count()
	}

	return deltaset.NoCount
}

func (a *deltaAdapter) get() (map[string]string, bool, error) {
	if a.fail {
		a.fail = false

		return maps.Clone(a.flags), false, errDeltaRead
	}

	plan := a.set.Plan()

	if !plan.Full {
		count := a.count()
		if a.set.Delta(a.store.read(plan.Since), count) == deltaset.NeedFull {
			plan.Full = true
		}
	}

	if plan.Full {
		a.set.Full(a.store.read(-1), a.count())
	}

	next := map[string]string{}
	for _, it := range a.set.Live() {
		next[it.Key] = string(it.Definition)
	}

	same := maps.Equal(next, a.flags)
	a.flags = next

	return maps.Clone(next), same, nil
}

type deltaFake struct {
	adapter *deltaAdapter
	store   *deltaStore
	mode    deltaset.Mode
}

func newDeltaFake(t *testing.T, mode deltaset.Mode) storetest.DeltaFixture {
	t.Helper()

	store := &deltaStore{records: map[string]deltaRecord{}}

	adapter, err := newDeltaAdapter(store, mode, 0)
	require.NoError(t, err)

	fake := &deltaFake{adapter: adapter, store: store, mode: mode}

	return storetest.DeltaFixture{Store: fake, Adapter: fake}
}

func (f *deltaFake) Mode() deltaset.Mode { return f.mode }

func (f *deltaFake) Put(key, definition string, updated, rev int64) {
	f.store.records[key] = deltaRecord{definition: definition, updated: updated, rev: rev}
}

func (f *deltaFake) PutWithoutUpdate(key, definition string) {
	f.store.records[key] = deltaRecord{definition: definition}
}

func (f *deltaFake) HardDelete(key string) { delete(f.store.records, key) }

func (f *deltaFake) Tombstone(key string, updated int64) {
	f.store.records[key] = deltaRecord{updated: updated, deleted: true}
}

func (f *deltaFake) Get(context.Context) (map[string]string, bool, error) { return f.adapter.get() }

func (f *deltaFake) Reads() int { return f.store.reads }

func (f *deltaFake) Advance(d time.Duration) { f.adapter.clock += d }

func (f *deltaFake) Restart() {
	adapter, err := newDeltaAdapter(f.store, f.mode, f.adapter.clock)
	if err != nil {
		panic(err) // only a mode that New refuses fails, and the fixture was made with a good one
	}

	f.adapter = adapter
}

func (f *deltaFake) FailNextRead() { f.adapter.fail = true }

func (f *deltaFake) SkewCount(n int) { f.store.skew = n }

func (f *deltaFake) Stats() deltaset.Stats { return f.adapter.set.Stats() }

func TestRunDeltaContract(t *testing.T) {
	t.Parallel()

	for _, mode := range []deltaset.Mode{deltaset.CountMode, deltaset.TombstoneMode} {
		t.Run(mode.String(), func(t *testing.T) {
			t.Parallel()

			storetest.RunDeltaContract(t, func(t *testing.T) storetest.DeltaFixture {
				t.Helper()

				return newDeltaFake(t, mode)
			})
		})
	}
}
