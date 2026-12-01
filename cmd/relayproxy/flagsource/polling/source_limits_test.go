package polling_test

import (
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/ratelimit"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/polling"
)

const emptySetFile = "flags: []\n"

// A pass that the request limit of the connection stops in the middle of a listing fails and keeps the pages it got:
// the next pass asks for the page after the last good one and does not start again, so a listing longer than the limit
// allows still ends.
func TestSource_Poll_RateLimitResumesFromTheLastPage(t *testing.T) {
	t.Parallel()

	files := map[string]string{}
	for i := range 5 {
		files[fmt.Sprintf("%sset-%d.yaml", setsPrefix, i)] = emptySetFile
	}

	store := newMemStore(files)
	store.pageSize = 2

	var elapsed atomic.Int64

	base := time.Unix(1_700_000_000, 0)
	now := func() time.Time { return base.Add(time.Duration(elapsed.Load())) }

	limited, lister := ratelimit.Wrap(connSrc, 2, store, store, now)
	src, err := polling.New(&polling.Config{
		Backends: map[string]polling.Backend{connSrc: {Store: limited, Lister: lister}},
		Sources:  []polling.SourceSpec{sourceSpec()}, Now: now,
	})
	require.NoError(t, err)

	// the limit allows two requests: two pages are listed, the third is refused
	_, err = pass(t, src)
	require.ErrorIs(t, err, polling.ErrPass)
	assert.Contains(t, err.Error(), ratelimit.ErrRateLimited.Error())
	assert.Equal(t, []string{"", setsPrefix + "set-1.yaml"}, store.listTokens())
	assert.Equal(t, uint64(1), limited.Refused())
	assert.Equal(t, uint64(1), src.Stats().Failures)

	// a second later the pass asks for the page after the last one it got, and lists the last page
	elapsed.Store(int64(time.Second))

	events, err := pass(t, src)
	require.ErrorIs(t, err, polling.ErrPass, "the reads of the flag set files meet the limit")
	assert.NotEmpty(
		t,
		passEvent(t, events).Incomplete,
		"a flag set file that was never read leaves its source incomplete",
	)
	assert.Equal(t,
		[]string{"", setsPrefix + "set-1.yaml", setsPrefix + "set-3.yaml"}, store.listTokens(),
		"the listing resumed after the last good page",
	)
}

func TestSource_Poll_Caps(t *testing.T) {
	t.Parallel()

	manySets := map[string]string{}
	for i := range 3 {
		manySets[fmt.Sprintf("%sset-%d.yaml", setsPrefix, i)] = emptySetFile
	}

	manyKeys := map[string]string{}
	for i := range 5 {
		manyKeys[fmt.Sprintf("%sset-%d.yaml", setsPrefix, i)] = emptySetFile
	}

	var manyEntries strings.Builder

	manyEntries.WriteString("flags:\n")

	for i := range polling.MaxEntries + 1 {
		fmt.Fprintf(&manyEntries, "  - {key: flags/f-%d.yaml}\n", i)
	}

	var manyPrefixes strings.Builder

	manyPrefixes.WriteString("flags:\n")

	for i := range polling.MaxPrefixEntries + 1 {
		fmt.Fprintf(&manyPrefixes, "  - {prefix: flags/p%d/}\n", i)
	}

	tests := []struct {
		name       string
		files      map[string]string
		tune       func(*polling.Config)
		wantPass   string
		wantReason flagsource.Reason
		wantDetail string
	}{
		{
			name: "more flag set files than the limit", files: manySets,
			tune: func(c *polling.Config) { c.MaxObjects = 2 }, wantPass: "3 flag set files, the limit is 2",
		},
		{
			name: "a listing longer than twice the limit", files: manyKeys,
			tune: func(c *polling.Config) { c.MaxObjects = 2 }, wantPass: "too many keys",
		},
		{
			name:  "a flag set file over its limit",
			files: map[string]string{setsPrefix + "a.yaml": setA + strings.Repeat("# padding\n", 10)},
			tune:  func(c *polling.Config) { c.MaxSetFileBytes = 40 }, wantReason: flagsource.ReasonTooLarge,
		},
		{
			name:  "a flag file over its limit",
			files: map[string]string{setsPrefix + "a.yaml": setA, fileA: flagFile(1)},
			tune:  func(c *polling.Config) { c.MaxObjectBytes = 10 }, wantReason: flagsource.ReasonTooLarge,
			wantDetail: "flags src/flags/a.yaml",
		},
		{
			name: "more entries than a flag set file may list",
			files: map[string]string{
				setsPrefix + "a.yaml": manyEntries.String(),
			},
			wantReason: flagsource.ReasonUnresolved,
			wantDetail: "more than",
		},
		{
			name: "more prefix entries than a flag set file may have",
			files: map[string]string{
				setsPrefix + "a.yaml": manyPrefixes.String(),
			},
			wantReason: flagsource.ReasonUnresolved,
			wantDetail: "prefix entries",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			src := newSource(t, newMemStore(tt.files), tt.tune)

			events, err := pass(t, src)

			if tt.wantPass != "" {
				require.ErrorIs(t, err, polling.ErrPass)
				assert.Contains(t, err.Error(), tt.wantPass)
				assert.Empty(t, events)

				return
			}

			require.NoError(t, err)
			require.NotEmpty(t, events)
			require.Equal(t, flagsource.KindUnreadable, events[0].Kind)
			assert.Equal(t, tt.wantReason, events[0].Reason)
			assert.Contains(t, events[0].Detail, tt.wantDetail)
		})
	}
}

// A flag set file may name the flag files below a prefix: they are found by the listing of the prefix, which comes
// with their markers, so a file that did not change costs no read, and the listing is made once however many flag set
// files name the prefix.
func TestSource_Poll_PrefixEntries(t *testing.T) {
	t.Parallel()

	store := newMemStore(map[string]string{
		setsPrefix + "a.yaml":       "apiKeys: [k]\nflags:\n  - {prefix: flags/team}\n",
		setsPrefix + "b.yaml":       "apiKeys: [l]\nflags:\n  - {prefix: flags/team/}\n",
		"flags/team/a.yaml":         flagFile(1),
		"flags/team/b.yml":          flagFile(2),
		"flags/team/skip.txt":       "no",
		"flags/team/.hidden.yaml":   flagFile(3),
		"flags/team/sub/deeper.yml": flagFile(4),
		"flags/other/c.yaml":        flagFile(5),
	})
	src := newSource(t, store, nil)

	events, err := pass(t, src)
	require.NoError(t, err)
	require.Equal(t, []flagsource.Kind{flagsource.KindSet, flagsource.KindSet, flagsource.KindPass}, kinds(events))

	for _, ev := range events[:2] {
		keys := make([]string, 0, len(ev.Files))
		for _, file := range ev.Files {
			keys = append(keys, file.Ref.Key)
			assert.NotEmpty(t, file.Marker)
		}

		assert.Equal(t, []string{"flags/team/a.yaml", "flags/team/b.yml", "flags/team/sub/deeper.yml"}, keys)
	}

	assert.Equal(t, int64(2), store.lists.Load(), "one listing of the source and one of the prefix")

	// nothing changed: the same two listings, and the files are asked for conditionally only when the listing has no
	// marker for them (it has), so no file is read again
	gets := store.gets.Load()
	events, err = pass(t, src)
	require.NoError(t, err)
	assert.Equal(t, []flagsource.Kind{flagsource.KindPass}, kinds(events))
	assert.Equal(t, int64(4), store.lists.Load())
	assert.Equal(t, gets, store.gets.Load(), "no object is read when its marker did not move")

	// a file below the prefix changed: both flag set files are sent again, and only the changed file is read
	store.put("flags/team/b.yml", flagFile(20))

	events, err = pass(t, src)
	require.NoError(t, err)
	assert.Equal(t, []flagsource.Kind{flagsource.KindSet, flagsource.KindSet, flagsource.KindPass}, kinds(events))
	assert.Equal(t, gets+1, store.gets.Load())
}

// The pass makes the requests that it needs and no more: one paged listing of each source, and a read only of what
// changed.
func TestSource_Poll_RequestCounts(t *testing.T) {
	t.Parallel()

	store := newMemStore(map[string]string{
		fileA: flagFile(1), fileB: flagFile(2), setsPrefix + "a.yaml": setA, setsPrefix + "b.yaml": setB,
	})
	store.pageSize = 1

	src := newSource(t, store, nil)

	_, err := pass(t, src)
	require.NoError(t, err)

	assert.Equal(
		t,
		int64(4),
		store.lists.Load(),
		"two pages of one listing, and one listing of the folder of the flag files (they share it)",
	)
	assert.Equal(t, int64(4), store.gets.Load(), "two flag set files and two flag files, each read once")

	_, err = pass(t, src)
	require.NoError(t, err)

	assert.Equal(t, int64(8), store.lists.Load(), "the same four listings again, none for one file")
	assert.Equal(t, int64(4), store.gets.Load(), "nothing changed in the listings: no object is read again")
	assert.Zero(t, store.notModified.Load())
	assert.Equal(t, 1, store.getsOf(setsPrefix+"a.yaml"))
}

// Only the listing of a store can fail a pass; a store that lists but cannot read is the problem of the flag set file.
func TestSource_Poll_ReadFailures(t *testing.T) {
	t.Parallel()

	store := newMemStore(map[string]string{fileA: flagFile(1), setsPrefix + "a.yaml": setA})
	store.denied[fileA] = true

	src := newSource(t, store, nil)

	events, err := pass(t, src)
	require.NoError(t, err)
	require.Equal(t, []flagsource.Kind{flagsource.KindUnreadable, flagsource.KindPass}, kinds(events))
	assert.Equal(t, flagsource.ReasonRefused, events[0].Reason)

	store.mu.Lock()
	store.failGet = true
	store.mu.Unlock()

	_, err = pass(t, src)
	require.Error(t, err)
}

var _ objectstore.Lister = (*memStore)(nil)

// A bucket with thousands of flag set files is one paged listing, one read for each file, and nothing more on the next
// pass: the cost follows the files that changed, not the number of files.
func TestSource_Poll_ManyFlagSetFiles(t *testing.T) {
	t.Parallel()

	const sets = 5000

	files := map[string]string{fileA: flagFile(1)}
	for i := range sets {
		files[fmt.Sprintf("%sset-%05d.yaml", setsPrefix, i)] = setA
	}

	store := newMemStore(files)
	src := newSource(t, store, func(c *polling.Config) { c.MaxObjects = 2 * sets })

	out := make(chan flagsource.Event, sets+2)
	require.NoError(t, src.Poll(t.Context(), out))
	assert.Len(t, out, sets+1, "an event for each flag set file, and the end of the pass")
	assert.EqualValues(t, 5, store.lists.Load(), "five pages of a thousand keys")
	assert.EqualValues(t, 1, store.heads.Load(), "and one request for the one key outside the source")
	assert.EqualValues(t, sets+1, store.gets.Load(), "each flag set file once, the flag file they share once")

	lists, gets, heads := store.lists.Load(), store.gets.Load(), store.heads.Load()

	for range sets + 1 {
		<-out
	}

	require.NoError(t, src.Poll(t.Context(), out))
	assert.Len(t, out, 1, "only the end of the pass")
	assert.EqualValues(t, 5, store.lists.Load()-lists)
	assert.EqualValues(t, 1, store.heads.Load()-heads)
	assert.Zero(t, store.gets.Load()-gets, "the flag file they share is unchanged in its listing: no read at all")
}

// An object that did not change costs no read, and a changed one costs one read: the request count follows the changes.
func TestSource_Poll_UnchangedObjectsAreNotRead(t *testing.T) {
	t.Parallel()

	store := newMemStore(map[string]string{
		setsPrefix + "a.yaml": setA, setsPrefix + "b.yaml": setB, fileA: flagFile(1), fileB: flagFile(2),
	})
	src := newSource(t, store, nil)

	_, err := pass(t, src)
	require.NoError(t, err)

	for _, key := range []string{setsPrefix + "a.yaml", setsPrefix + "b.yaml", fileA, fileB} {
		assert.Equal(t, 1, store.getsOf(key), key)
	}

	for range 3 {
		events, passErr := pass(t, src)
		require.NoError(t, passErr)
		assert.Equal(t, []flagsource.Kind{flagsource.KindPass}, kinds(events))
	}

	for _, key := range []string{setsPrefix + "a.yaml", setsPrefix + "b.yaml", fileA, fileB} {
		assert.Equal(t, 1, store.getsOf(key), "%s: three passes with no change read nothing", key)
	}

	store.put(fileB, flagFile(20))

	_, err = pass(t, src)
	require.NoError(t, err)

	assert.Equal(t, 2, store.getsOf(fileB), "the changed object is read once")
	assert.Equal(t, 1, store.getsOf(fileA), "the others are not")
	assert.Equal(t, 1, store.getsOf(setsPrefix+"b.yaml"))
}

// An object that the listing says is over its limit is never requested: not a byte of it is downloaded.
func TestSource_Poll_OversizeObjectIsNotRequested(t *testing.T) {
	t.Parallel()

	large := flagFile(1) + "# " + strings.Repeat("x", 500)
	store := newMemStore(map[string]string{
		setsPrefix + "key.yaml":    "apiKeys: [key-k]\nflags:\n  - {key: flags/big.yaml}\n",
		setsPrefix + "prefix.yaml": "apiKeys: [key-p]\nflags:\n  - {prefix: dir/}\n",
		"flags/big.yaml":           large,
		"dir/big.yaml":             large,
	})
	src := newSource(t, store, func(c *polling.Config) { c.MaxObjectBytes = 100 })

	events, err := pass(t, src)
	require.NoError(t, err)

	reasons := map[string]flagsource.Reason{}

	for i := range events {
		if events[i].Kind == flagsource.KindUnreadable {
			reasons[events[i].Set.Key] = events[i].Reason
		}
	}

	assert.Equal(t, map[string]flagsource.Reason{
		setsPrefix + "key.yaml": flagsource.ReasonTooLarge, setsPrefix + "prefix.yaml": flagsource.ReasonTooLarge,
	}, reasons)
	assert.Zero(t, store.getsOf("flags/big.yaml"), "named by its key: not requested")
	assert.Zero(t, store.getsOf("dir/big.yaml"), "found under a prefix: not requested")
}
