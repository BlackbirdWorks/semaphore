package storetest_test

import (
	"context"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"maps"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storetest"
)

const deltaFile = "flags"

var errDeltaRead = errors.New("the read failed")

type deltaRecord struct {
	definition string
	updated    int64
	rev        int64
	deleted    bool
	unreadable bool
}

// deltaStore is one flag file in the fake store: a delta query by update time (an item without one is in no delta, as
// in a sparse index), a count and an optional store clock. It survives a restart.
type deltaStore struct {
	storetest.NoStoreCapabilities

	records  map[string]deltaRecord
	reads    int
	skew     int
	storeNow int64
	hasNow   bool
	noClock  bool
}

// countStore is a store with a counter that can be skewed.
type countStore struct{ *deltaStore }

// tombstoneStore has delete markers.
type tombstoneStore struct{ *deltaStore }

// deltaAdapter is a minimal adapter: the pass logic every real adapter has, over the fake store.
type deltaAdapter struct {
	storetest.NoAdapterCapabilities

	store   *deltaStore
	group   *deltaset.Group
	flags   map[string]string
	other   *deltaAdapter
	clock   *time.Duration
	mode    deltaset.Mode
	fail    bool
	boom    bool
	changed bool
	served  bool
}

func (s *deltaStore) Put(key, definition string, updated, rev int64) {
	s.records[key] = deltaRecord{definition: definition, updated: updated, rev: rev}
}

func (s *deltaStore) PutWithoutUpdate(key, definition string) {
	s.records[key] = deltaRecord{definition: definition}
}

// PutUnreadable writes an item that the adapter reads as unreadable.
func (s *deltaStore) PutUnreadable(key string, updated int64) bool {
	s.records[key] = deltaRecord{updated: updated, unreadable: true}

	return true
}

func (s *deltaStore) HardDelete(key string) { delete(s.records, key) }

func (s *deltaStore) Reads() int { return s.reads }

// SetStoreNow sets the clock of the store, unless the fake is made without one.
func (s *deltaStore) SetStoreNow(ms int64) bool {
	if s.noClock {
		return false
	}

	s.storeNow, s.hasNow = ms, true

	return true
}

func (s *countStore) SkewCount(n int) bool {
	s.skew = n

	return true
}

func (s *tombstoneStore) Tombstone(key string, updated int64) bool {
	s.records[key] = deltaRecord{updated: updated, deleted: true}

	return true
}

func newDeltaAdapter(store *deltaStore, mode deltaset.Mode, clock *time.Duration) (*deltaAdapter, error) {
	group, err := deltaset.NewGroup(deltaset.Config{Mode: mode, Elapsed: func() time.Duration { return *clock }})
	if err != nil {
		return nil, fmt.Errorf("new group: %w", err)
	}

	return &deltaAdapter{store: store, group: group, mode: mode, clock: clock, flags: map[string]string{}}, nil
}

func (a *deltaAdapter) Mode() deltaset.Mode { return a.mode }

func (a *deltaAdapter) Get(ctx context.Context) (map[string]string, bool, error) {
	if a.fail {
		a.fail = false

		return maps.Clone(a.flags), false, errDeltaRead
	}

	err := a.group.Pass(ctx, deltaFile, func(set *deltaset.Set) error {
		if a.boom {
			a.boom = false

			panic("the store read blew up")
		}

		a.pass(set)

		if a.changed || !a.served {
			next := map[string]string{}
			for _, it := range set.Live() {
				next[it.Key] = string(it.Definition)
			}

			a.flags = next
		}

		return nil
	})
	if err != nil {
		return maps.Clone(a.flags), false, fmt.Errorf("pass: %w", err)
	}

	notModified := a.served && !a.changed
	a.served = true

	return maps.Clone(a.flags), notModified, nil
}

func (a *deltaAdapter) Advance(d time.Duration) { *a.clock += d }

func (a *deltaAdapter) Restart() {
	fresh, err := newDeltaAdapter(a.store, a.mode, a.clock)
	if err != nil {
		panic(err) // only a mode that NewGroup refuses fails, and the fixture was made with a good one
	}

	*a = *fresh
}

func (a *deltaAdapter) FailNextRead() { a.fail = true }

func (a *deltaAdapter) PanicNextRead() bool {
	a.boom = true

	return true
}

func (a *deltaAdapter) Stats() deltaset.Stats { return a.group.Stats()[0].Stats }

func (a *deltaAdapter) SecondFile() (storetest.DeltaFixture, bool) {
	if a.other == nil {
		store := &deltaStore{records: map[string]deltaRecord{}, noClock: a.store.noClock}

		other, err := newDeltaAdapter(store, a.mode, a.clock)
		if err != nil {
			panic(err) // as in Restart
		}

		a.other = other
	}

	return fixtureFor(a.mode, a.other), true
}

func fixtureFor(mode deltaset.Mode, adapter *deltaAdapter) storetest.DeltaFixture {
	fixture := storetest.DeltaFixture{Adapter: adapter}

	if mode == deltaset.CountMode {
		fixture.Store = &countStore{adapter.store}
	} else {
		fixture.Store = &tombstoneStore{adapter.store}
	}

	return fixture
}

func newDeltaFake(t *testing.T, mode deltaset.Mode, noClock bool) storetest.DeltaFixture {
	t.Helper()

	store := &deltaStore{records: map[string]deltaRecord{}, noClock: noClock}

	adapter, err := newDeltaAdapter(store, mode, new(time.Duration))
	require.NoError(t, err)

	return fixtureFor(mode, adapter)
}

func TestRunDeltaContract(t *testing.T) {
	t.Parallel()

	for _, mode := range []deltaset.Mode{deltaset.CountMode, deltaset.TombstoneMode} {
		t.Run(mode.String(), func(t *testing.T) {
			t.Parallel()

			storetest.RunDeltaContract(t, func(t *testing.T) storetest.DeltaFixture {
				t.Helper()

				return newDeltaFake(t, mode, false)
			})
		})
	}
}

// TestRunDeltaContract_WithoutStoreNow runs the suite over a fake whose store has no clock, as an adapter would that
// states so with a reason: the clock row and the weaker far-future branch both pass.
func TestRunDeltaContract_WithoutStoreNow(t *testing.T) {
	t.Parallel()

	for _, mode := range []deltaset.Mode{deltaset.CountMode, deltaset.TombstoneMode} {
		t.Run(mode.String(), func(t *testing.T) {
			t.Parallel()

			storetest.RunDeltaContract(t, func(t *testing.T) storetest.DeltaFixture {
				t.Helper()

				return newDeltaFake(t, mode, true)
			}, storetest.WithoutStoreNow("the fake store has no clock"))
		})
	}
}

// TestRunDeltaContract_Synctest runs the suite with every row in a bubble: the fake has no sockets, and a row that the
// fake cannot run is still reported as skipped.
func TestRunDeltaContract_Synctest(t *testing.T) {
	t.Parallel()

	for _, mode := range []deltaset.Mode{deltaset.CountMode, deltaset.TombstoneMode} {
		t.Run(mode.String(), func(t *testing.T) {
			t.Parallel()

			storetest.RunDeltaContract(t, func(t *testing.T) storetest.DeltaFixture {
				t.Helper()

				return newDeltaFake(t, mode, false)
			}, storetest.WithSynctest())
		})
	}
}

func (a *deltaAdapter) rd(items []deltaset.Item) deltaset.Read {
	r := deltaset.Read{Items: items, StoreNow: a.store.storeNow, HasStoreNow: a.store.hasNow,
		Authority: deltaset.Primary}
	if a.mode == deltaset.CountMode {
		r.Count, r.HasCount = a.store.count(), true
	}

	return r
}

func (a *deltaAdapter) pass(set *deltaset.Set) {
	plan := set.Plan()

	if !plan.Full {
		res := set.Delta(a.rd(a.store.read(plan.Since, false)))
		if res.Outcome == deltaset.Committed {
			a.changed = res.Changed

			return
		}
	}

	a.changed = set.Full(a.rd(a.store.read(0, true))).Changed
}

func (s *deltaStore) read(since int64, full bool) []deltaset.Item {
	var out []deltaset.Item

	for key, r := range s.records {
		if !full && (r.updated <= 0 || r.updated < since) {
			continue
		}

		out = append(out, deltaset.Item{
			Key: key, Definition: jsontext.Value(r.definition), Updated: r.updated, Rev: r.rev, Deleted: r.deleted,
			Unreadable: r.unreadable,
		})
	}

	s.reads += len(out)

	return out
}

// count is the number of live items (a tombstone is not live) plus the skew.
func (s *deltaStore) count() int {
	total := s.skew

	for _, r := range s.records {
		if !r.deleted {
			total++
		}
	}

	return total
}
