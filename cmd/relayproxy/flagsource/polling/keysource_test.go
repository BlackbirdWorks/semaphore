package polling_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/polling"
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
// read that the store answers as not modified, a changed one is sent again, a missing one is gone, and a store that
// fails keeps what was sent.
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

	// the flag set file is removed: it is gone, like an object that left a listing
	store.remove(setKey)

	events, err = pass(t, src)
	require.NoError(t, err)
	require.Equal(t, []flagsource.Kind{flagsource.KindGone, flagsource.KindPass}, kinds(events))
	assert.Equal(t, flagsource.Ref{Connection: connSrc, Key: setKey}, events[0].Set)
	assert.Empty(t, events[1].Present)

	// and it is back
	store.put(setKey, setA)

	events, err = pass(t, src)
	require.NoError(t, err)
	assert.Equal(t, []flagsource.Kind{flagsource.KindSet, flagsource.KindPass}, kinds(events))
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
