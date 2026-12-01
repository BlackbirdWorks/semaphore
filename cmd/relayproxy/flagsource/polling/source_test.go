package polling_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource"
)

func TestSource_Poll_Events(t *testing.T) {
	t.Parallel()

	store := newMemStore(map[string]string{fileA: flagFile(1), fileB: flagFile(2), setsPrefix + "a.yaml": setA})
	src := newSource(t, store, nil)

	// the first pass: the flag set file with the bytes of the flag file it names, then the end of the pass
	events, err := pass(t, src)
	require.NoError(t, err)
	require.Equal(t, []flagsource.Kind{flagsource.KindSet, flagsource.KindPass}, kinds(events))

	set := events[0]
	assert.Equal(t, flagsource.Ref{Connection: connSrc, Key: setsPrefix + "a.yaml"}, set.Set)
	assert.Equal(t, setA, string(set.Bytes))
	assert.NotEmpty(t, set.Marker)
	require.Len(t, set.Files, 1)
	assert.Equal(t, flagsource.File{
		Ref: flagsource.Ref{Connection: connSrc, Key: fileA}, Kind: flagsource.FileFlags,
		Marker: set.Files[0].Marker, Bytes: []byte(flagFile(1)),
	}, set.Files[0])
	assert.Equal(t, []flagsource.Ref{set.Set}, events[1].Present)

	// nothing changed: only the end of the pass, and one list and no read of an unchanged flag set file
	lists, gets, heads := store.lists.Load(), store.gets.Load(), store.heads.Load()
	events, err = pass(t, src)
	require.NoError(t, err)
	assert.Equal(t, []flagsource.Kind{flagsource.KindPass}, kinds(events))
	assert.Equal(t, lists+1, store.lists.Load(), "one list per source per pass")
	assert.Equal(t, heads+1, store.heads.Load(), "one request for the one flag file outside the source")
	assert.Equal(t, gets, store.gets.Load(), "no object is read: the listings say that nothing changed")
	assert.Zero(t, store.notModified.Load())

	// a changed flag file: the flag set file that names it is sent again, with the new bytes
	store.put(fileA, flagFile(10))

	events, err = pass(t, src)
	require.NoError(t, err)
	require.Equal(t, []flagsource.Kind{flagsource.KindSet, flagsource.KindPass}, kinds(events))
	assert.Equal(t, flagFile(10), string(events[0].Files[0].Bytes))

	// a vanished flag set file: gone, and no longer present
	store.remove(setsPrefix + "a.yaml")

	events, err = pass(t, src)
	require.NoError(t, err)
	require.Equal(t, []flagsource.Kind{flagsource.KindGone, flagsource.KindPass}, kinds(events))
	assert.Equal(t, set.Set, events[0].Set)
	assert.Empty(t, events[1].Present)
}

func TestSource_Poll_Unreadable(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		files      map[string]string
		wantReason flagsource.Reason
		wantDetail string
	}{
		{
			name:       "a flag file that is not there",
			files:      map[string]string{setsPrefix + "a.yaml": setA},
			wantReason: flagsource.ReasonNotFound, wantDetail: "flags src/flags/a.yaml: the object does not exist",
		},
		{
			name: "a connection that the bootstrap file does not have",
			files: map[string]string{
				setsPrefix + "a.yaml": "flags:\n  - {connection: elsewhere, key: x.yaml}\n",
			},
			wantReason: flagsource.ReasonUnresolved, wantDetail: "elsewhere",
		},
		{
			name:       "a key with a parent element",
			files:      map[string]string{setsPrefix + "a.yaml": "flags:\n  - {key: ../x.yaml}\n"},
			wantReason: flagsource.ReasonUnresolved, wantDetail: ". or .. element",
		},
		{
			name:       "an entry with a key and a prefix",
			files:      map[string]string{setsPrefix + "a.yaml": "flags:\n  - {key: a.yaml, prefix: b/}\n"},
			wantReason: flagsource.ReasonUnresolved, wantDetail: "exactly one of key and prefix",
		},
		{
			name:       "an extension that is not read",
			files:      map[string]string{setsPrefix + "a.yaml": "flags:\n  - {key: a.txt}\n"},
			wantReason: flagsource.ReasonUnresolved, wantDetail: "the extension",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			src := newSource(t, newMemStore(tt.files), nil)

			events, err := pass(t, src)
			require.NoError(t, err)
			require.Equal(t, []flagsource.Kind{flagsource.KindUnreadable, flagsource.KindPass}, kinds(events))
			assert.Equal(t, tt.wantReason, events[0].Reason)
			assert.Contains(t, events[0].Detail, tt.wantDetail)
		})
	}
}

// A flag set file that cannot be decoded is sent as it is: the consumer finds the problem, the source has nothing to
// resolve.
func TestSource_Poll_UndecodableSetFile(t *testing.T) {
	t.Parallel()

	src := newSource(t, newMemStore(map[string]string{setsPrefix + "a.yaml": "flags: [oops\n"}), nil)

	events, err := pass(t, src)
	require.NoError(t, err)
	require.Equal(t, []flagsource.Kind{flagsource.KindSet, flagsource.KindPass}, kinds(events))
	assert.Empty(t, events[0].Files)
	assert.Equal(t, "flags: [oops\n", string(events[0].Bytes))
}

func TestSource_Poll_FailedPass(t *testing.T) {
	t.Parallel()

	store := newMemStore(map[string]string{fileA: flagFile(1), setsPrefix + "a.yaml": setA})
	src := newSource(t, store, nil)

	_, err := pass(t, src)
	require.NoError(t, err)

	store.mu.Lock()
	store.failList, store.failErr = true, errDown
	store.mu.Unlock()

	events, err := pass(t, src)
	require.Error(t, err)
	assert.Empty(t, events, "a failed pass sends nothing")
	assert.Equal(t, uint64(1), src.Stats().Failures)
	assert.NotEmpty(t, src.Stats().LastError)
	assert.Equal(t, uint64(1), src.Stats().Passes)
}
