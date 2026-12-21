package polling_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/polling"
	"github.com/blackbirdworks/semaphore/testhelpers"
)

const setKey = "sets/a.yaml"

// keyedSource is a source on a store that cannot list, whose one flag set file is named by its key.
func keyedSource(t *testing.T, store *memStore) *polling.Source {
	t.Helper()

	src, err := polling.New(&polling.Config{
		Backends:    map[string]polling.Backend{connSrc: {Store: store}},
		Sources:     []polling.SourceSpec{{Connection: connSrc, Key: setKey}},
		Concurrency: 2,
	})
	require.NoError(t, err)

	return src
}

// A flag set file that a source names by its key is read without any listing: an unchanged file costs a conditional
// read that the store answers as not modified, a changed one is sent again, and a store that fails keeps what was sent.
func TestSource_Poll_KeySource(t *testing.T) {
	t.Parallel()

	store := newMemStore(map[string]string{setKey: setA, fileA: flagFile(1)})
	src := keyedSource(t, store)

	events, err := pass(t, src)
	require.NoError(t, err)
	require.Equal(t, []flagsource.Kind{flagsource.KindSet, flagsource.KindPass}, kinds(events))
	assert.Equal(t, flagsource.Ref{Connection: connSrc, Key: setKey}, events[0].Set)
	require.Len(t, events[0].Files, 1)
	assert.Equal(t, fileA, events[0].Files[0].Ref.Key)

	// unchanged: nothing is sent, nothing is listed, and both objects are asked for with their validator
	events, err = pass(t, src)
	require.NoError(t, err)
	assert.Equal(t, []flagsource.Kind{flagsource.KindPass}, kinds(events))
	assert.Equal(t, []flagsource.Ref{{Connection: connSrc, Key: setKey}}, events[0].Present)
	assert.EqualValues(t, 2, store.notModified.Load())
	assert.Zero(t, store.lists.Load()+store.heads.Load())

	// a changed flag file
	store.put(fileA, flagFile(2))

	events, err = pass(t, src)
	require.NoError(t, err)
	assert.Equal(t, []flagsource.Kind{flagsource.KindSet, flagsource.KindPass}, kinds(events))

	// the server fails: the pass is partial, nothing is gone
	store.mu.Lock()
	store.failGet = true
	store.mu.Unlock()

	events, err = pass(t, src)
	require.ErrorIs(t, err, polling.ErrPass)
	assert.NotContains(t, kinds(events), flagsource.KindGone)

	store.mu.Lock()
	store.failGet = false
	store.mu.Unlock()

	// the flag set file is back
	store.put(setKey, setA)

	events, err = pass(t, src)
	require.NoError(t, err)
	assert.NotContains(t, kinds(events), flagsource.KindGone)
}

// A flag set file that a source names by its key and that was served keeps what was served when the server stops
// having it or refuses it for a while (as GO Feature Flag keeps its last flags when a retrieval fails): the file is a
// problem of the moment, with the reason of a failed store, nothing is gone, and the file is served again when it is
// back. Only the removal of the key from the sources removes the flag set file.
func TestSource_Poll_KeySourceKeepsWhatWasServed(t *testing.T) {
	t.Parallel()

	tests := []struct {
		breakIt func(*memStore)
		fix     func(*memStore)
		name    string
	}{
		{
			name:    "not found",
			breakIt: func(m *memStore) { m.remove(setKey) },
			fix:     func(m *memStore) { m.put(setKey, setA) },
		},
		{
			name: "refused",
			breakIt: func(m *memStore) {
				m.mu.Lock()
				defer m.mu.Unlock()

				m.denied[setKey] = true
			},
			fix: func(m *memStore) {
				m.mu.Lock()
				defer m.mu.Unlock()

				delete(m.denied, setKey)
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := newMemStore(map[string]string{setKey: setA, fileA: flagFile(1)})
			src := keyedSource(t, store)
			ref := flagsource.Ref{Connection: connSrc, Key: setKey}

			_, err := pass(t, src)
			require.NoError(t, err)

			tt.breakIt(store)

			events, err := pass(t, src)
			require.NoError(t, err)
			require.Equal(t, []flagsource.Kind{flagsource.KindUnreadable, flagsource.KindPass}, kinds(events))
			assert.Equal(t, ref, events[0].Set)
			assert.Equal(t, flagsource.ReasonUnavailable, events[0].Reason)
			assert.Contains(t, events[0].Detail, "the last version is kept", "a version was served: it stays")
			assert.Empty(t, events[0].Bytes, "the claims the consumer knows stay")
			assert.Equal(t, []flagsource.Ref{ref}, events[1].Present, "the flag set file is still present")

			// the same problem again is told once
			events, err = pass(t, src)
			require.NoError(t, err)
			require.Equal(t, []flagsource.Kind{flagsource.KindPass}, kinds(events))
			assert.Equal(t, []flagsource.Ref{ref}, events[0].Present)

			tt.fix(store)

			events, err = pass(t, src)
			require.NoError(t, err)
			require.Equal(t, []flagsource.Kind{flagsource.KindSet, flagsource.KindPass}, kinds(events))

			// the operator removes the key line: now it is gone
			changed, err := src.SetSources(nil)
			require.NoError(t, err)
			assert.True(t, changed)

			events, err = pass(t, src)
			require.NoError(t, err)
			require.Equal(t, []flagsource.Kind{flagsource.KindGone, flagsource.KindPass}, kinds(events))
			assert.Equal(t, ref, events[0].Set)
		})
	}
}

// A key that was never served and is refused is not there yet and claims nothing.
func TestSource_Poll_KeySourceRefusedAtStart(t *testing.T) {
	t.Parallel()

	store := newMemStore(map[string]string{setKey: setA, fileA: flagFile(1)})
	store.denied[setKey] = true
	src := keyedSource(t, store)

	events, err := pass(t, src)
	require.NoError(t, err)
	require.Equal(t, []flagsource.Kind{flagsource.KindUnreadable, flagsource.KindPass}, kinds(events))
	assert.Equal(t, flagsource.ReasonRefused, events[0].Reason)
	assert.NotContains(t, events[0].Detail, "the last version is kept", "nothing was ever served: nothing is kept")

	// the same refusal on the next pass emits nothing and never flips to "the last version is kept"
	events, err = pass(t, src)
	require.NoError(t, err)
	assert.Equal(t, []flagsource.Kind{flagsource.KindPass}, kinds(events))
}

// A key whose first read failed for a moment and that is refused afterwards was never served: the problem is the plain
// one, not "the last version is kept" (there is none), while a served one that is refused keeps its version.
func TestSource_Poll_KeySourceRefusedAfterAFailedFirstReadKeepsNothing(t *testing.T) {
	t.Parallel()

	store := newMemStore(map[string]string{setKey: setA, fileA: flagFile(1)})
	store.flaky[setKey] = true

	src := keyedSource(t, store)

	events, err2 := pass(t, src)
	testhelpers.LogError(t, err2)
	require.Equal(t, flagsource.KindUnreadable, events[0].Kind)
	require.Equal(t, flagsource.ReasonUnavailable, events[0].Reason)

	store.mu.Lock()
	store.flaky[setKey], store.denied[setKey] = false, true
	store.mu.Unlock()

	events, err := pass(t, src)
	require.NoError(t, err)
	require.Equal(t, flagsource.KindUnreadable, events[0].Kind)
	assert.Equal(t, flagsource.ReasonRefused, events[0].Reason, "the plain problem")
	assert.NotContains(t, events[0].Detail, "the last version is kept", "nothing was ever served: nothing is kept")
}

// A key that is missing on the first pass is not an error: the source has nothing from it yet.
func TestSource_Poll_KeySourceMissingAtStart(t *testing.T) {
	t.Parallel()

	store := newMemStore(nil)
	src := keyedSource(t, store)

	events, err := pass(t, src)
	require.NoError(t, err)
	assert.Equal(t, []flagsource.Kind{flagsource.KindPass}, kinds(events))
	assert.Empty(t, events[0].Present)
	assert.Empty(t, events[0].Incomplete)
}

// A source that lists and a source that names a key work side by side, the first source of a flag set file ranks it.
func TestSource_Poll_KeySourceNextToAListedOne(t *testing.T) {
	t.Parallel()

	store := newMemStore(map[string]string{
		setKey: setA, setsPrefix + "b.yaml": setB, fileA: flagFile(1), fileB: flagFile(2),
	})

	src, err := polling.New(&polling.Config{
		Backends: map[string]polling.Backend{connSrc: {Store: store, Lister: store}},
		Sources: []polling.SourceSpec{
			{Connection: connSrc, Key: setKey}, {Connection: connSrc, Prefix: "sets"}, sourceSpec(),
		},
		Concurrency: 2,
	})
	require.NoError(t, err)

	events, err := pass(t, src)
	require.NoError(t, err)
	require.Equal(t, []flagsource.Kind{flagsource.KindSet, flagsource.KindSet, flagsource.KindPass}, kinds(events))

	ranks := map[string]int{}

	for _, ev := range events[:2] {
		ranks[ev.Set.Key] = ev.Rank
	}

	assert.Equal(t, map[string]int{setKey: 1, setsPrefix + "b.yaml": 3}, ranks)
}

// A prefix entry of a flag set file on a connection that cannot list is a problem of that file only.
func TestSource_Poll_KeySourcePrefixEntry(t *testing.T) {
	t.Parallel()

	store := newMemStore(map[string]string{setKey: "apiKeys: [key-a]\nflags:\n  - {prefix: flags/}\n"})
	src := keyedSource(t, store)

	events, err := pass(t, src)
	require.NoError(t, err)
	require.Equal(t, []flagsource.Kind{flagsource.KindUnreadable, flagsource.KindPass}, kinds(events))
	assert.Contains(t, events[0].Detail, "cannot list a prefix")
}

func TestSource_New_RefusesKeySources(t *testing.T) {
	t.Parallel()

	store := newMemStore(nil)

	tests := []struct {
		want    error
		name    string
		sources []polling.SourceSpec
	}{
		{name: "key and prefix", want: polling.ErrInvalidSpec,
			sources: []polling.SourceSpec{{Connection: connSrc, Key: setKey, Prefix: "sets/"}}},
		{name: "a key that is no flag set file", want: polling.ErrInvalidSpec,
			sources: []polling.SourceSpec{{Connection: connSrc, Key: "sets/a.txt"}}},
		{name: "a key that leaves the base", want: polling.ErrInvalidSpec,
			sources: []polling.SourceSpec{{Connection: connSrc, Key: "../a.yaml"}}},
		{name: "a prefix on a connection that cannot list", want: polling.ErrNoLister,
			sources: []polling.SourceSpec{{Connection: connSrc, Prefix: "sets/"}}},
		{name: "an unknown connection", want: polling.ErrUnknownConnection,
			sources: []polling.SourceSpec{{Connection: "nope", Key: setKey}}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, err := polling.New(&polling.Config{
				Backends: map[string]polling.Backend{connSrc: {Store: store}}, Sources: tt.sources,
			})
			require.ErrorIs(t, err, tt.want)
		})
	}
}

// The same key twice is one source.
func TestSource_SetSources_KeySources(t *testing.T) {
	t.Parallel()

	src := keyedSource(t, newMemStore(nil))
	same := polling.SourceSpec{Connection: connSrc, Key: setKey}

	changed, err := src.SetSources([]polling.SourceSpec{same, same})
	require.NoError(t, err)
	assert.False(t, changed)

	changed, err = src.SetSources([]polling.SourceSpec{{Connection: connSrc, Key: "sets/b.yaml"}})
	require.NoError(t, err)
	assert.True(t, changed)
}

// A key whose flag set file is larger than the limit is read with that limit: the file is unreadable for a reason that
// no retry fixes, it claims nothing, and the status text says only that it is too large.
func TestSource_Poll_KeySourceTooLargeAtStart(t *testing.T) {
	t.Parallel()

	store := newMemStore(map[string]string{setKey: setA, fileA: flagFile(1)})

	src, err := polling.New(&polling.Config{
		Backends:        map[string]polling.Backend{connSrc: {Store: store}},
		Sources:         []polling.SourceSpec{{Connection: connSrc, Key: setKey}},
		Concurrency:     2,
		MaxSetFileBytes: 4,
	})
	require.NoError(t, err)

	events, err := pass(t, src)
	require.NoError(t, err)
	require.Equal(t, []flagsource.Kind{flagsource.KindUnreadable, flagsource.KindPass}, kinds(events))
	assert.Empty(t, events[0].Bytes)
	assert.False(t, events[0].Reason.Transient())
	assert.Equal(t, flagsource.ReasonTooLarge, events[0].Reason)
	assert.Equal(t, "the object is over 4 bytes", events[0].Detail)
}

// A key source that was never served stays unserved after any non-transient KindUnreadable (401/403 refusal or
// oversized): a repeated refusal stays silent, a transition to refusal reports plain ReasonRefused without
// "the last version is kept", and removing the file emits KindGone rather than keeping a non-existent version.
func TestSource_Poll_KeySourceNeverServedStaysRefusedWithoutKeptText(t *testing.T) {
	t.Parallel()

	tests := []struct {
		mutate     func(*memStore)
		name       string
		wantReason flagsource.Reason
		wantDetail string
		wantKinds  []flagsource.Kind
		maxBytes   int64
		startDeny  bool
	}{
		{
			name:      "refused at start stays refused silently",
			startDeny: true,
			mutate:    func(*memStore) {},
			wantKinds: []flagsource.Kind{flagsource.KindPass},
		},
		{
			name:       "oversized at start then refused",
			maxBytes:   4,
			mutate:     func(m *memStore) { m.denied[setKey] = true },
			wantKinds:  []flagsource.Kind{flagsource.KindUnreadable, flagsource.KindPass},
			wantReason: flagsource.ReasonRefused,
			wantDetail: "the store refuses the object (denied)",
		},
		{
			name:      "refused at start then missing",
			startDeny: true,
			mutate: func(m *memStore) {
				delete(m.denied, setKey)
				m.remove(setKey)
			},
			wantKinds: []flagsource.Kind{flagsource.KindGone, flagsource.KindPass},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := newMemStore(map[string]string{setKey: setA, fileA: flagFile(1)})
			if tt.startDeny {
				store.denied[setKey] = true
			}

			src, err := polling.New(&polling.Config{
				Backends:        map[string]polling.Backend{connSrc: {Store: store}},
				Sources:         []polling.SourceSpec{{Connection: connSrc, Key: setKey}},
				Concurrency:     2,
				MaxSetFileBytes: tt.maxBytes,
			})
			require.NoError(t, err)

			events, err := pass(t, src)
			require.NoError(t, err)
			require.Equal(t, []flagsource.Kind{flagsource.KindUnreadable, flagsource.KindPass}, kinds(events))

			tt.mutate(store)

			events, err = pass(t, src)
			require.NoError(t, err)
			require.Equal(t, tt.wantKinds, kinds(events))

			if tt.wantReason != "" {
				assert.Equal(t, tt.wantReason, events[0].Reason)
				assert.Equal(t, tt.wantDetail, events[0].Detail)
				assert.NotContains(t, events[0].Detail, "the last version is kept")
			}
		})
	}
}
