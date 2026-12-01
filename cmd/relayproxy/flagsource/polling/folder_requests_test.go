package polling_test

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/ratelimit"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/polling"
)

// counts are the requests of a store.
type counts struct{ lists, heads, gets int64 }

func (m *memStore) counts() counts {
	return counts{lists: m.lists.Load(), heads: m.heads.Load(), gets: m.gets.Load()}
}

func (c counts) since(before counts) counts {
	return counts{lists: c.lists - before.lists, heads: c.heads - before.heads, gets: c.gets - before.gets}
}

// setNaming is a flag set file that names the flag files by key.
func setNaming(apiKey string, keys ...string) string {
	var text strings.Builder

	text.WriteString("apiKeys: [" + apiKey + "]\nflags:\n")

	for _, key := range keys {
		text.WriteString("  - {key: " + key + "}\n")
	}

	return text.String()
}

// flagFilesIn makes count flag files named <dir>f-<n>.yaml, and the keys.
func flagFilesIn(store *memStore, dir string, count int) []string {
	keys := make([]string, 0, count)

	for i := range count {
		key := fmt.Sprintf("%sf-%03d.yaml", dir, i)
		store.put(key, flagFile(i+1))

		keys = append(keys, key)
	}

	return keys
}

// A flag file outside the prefix of every source costs requests by its folder, not by its file: one listing for a
// folder with several of them, one request for a folder with one, and a bounded number of pages for a folder with many
// foreign keys. An unchanged pass reads nothing.
func TestSource_Poll_FlagFilesOutsideTheSources_RequestsPerPass(t *testing.T) {
	t.Parallel()

	tests := []struct {
		// build fills the store and returns the keys that the one flag set file names
		build         func(store *memStore) []string
		name          string
		noHead        bool
		wantFirst     counts
		wantUnchanged counts
	}{
		{
			name: "100 files in one folder",
			build: func(store *memStore) []string {
				return flagFilesIn(store, "flags/", 100)
			},
			wantFirst:     counts{lists: 2, gets: 101},
			wantUnchanged: counts{lists: 2},
		},
		{
			name: "100 files in 10 folders",
			build: func(store *memStore) []string {
				keys := make([]string, 0, 100)
				for i := range 10 {
					keys = append(keys, flagFilesIn(store, fmt.Sprintf("flags/d%d/", i), 10)...)
				}

				return keys
			},
			wantFirst:     counts{lists: 11, gets: 101},
			wantUnchanged: counts{lists: 11},
		},
		{
			name: "1 file in each of 100 folders",
			build: func(store *memStore) []string {
				keys := make([]string, 0, 100)
				for i := range 100 {
					keys = append(keys, flagFilesIn(store, fmt.Sprintf("flags/d%03d/", i), 1)...)
				}

				return keys
			},
			wantFirst:     counts{lists: 1, heads: 100, gets: 101},
			wantUnchanged: counts{lists: 1, heads: 100},
		},
		{
			name:   "1 file in each of 3 folders, on a store without a request for one key",
			noHead: true,
			build: func(store *memStore) []string {
				keys := make([]string, 0, 3)
				for i := range 3 {
					keys = append(keys, flagFilesIn(store, fmt.Sprintf("flags/d%d/", i), 1)...)
				}

				return keys
			},
			wantFirst:     counts{lists: 4, gets: 4},
			wantUnchanged: counts{lists: 4},
		},
		{
			name: "many files in a folder on a store without a request for one key: still one list",
			build: func(store *memStore) []string {
				return flagFilesIn(store, "flags/", 5)
			},
			noHead:        true,
			wantFirst:     counts{lists: 2, gets: 6},
			wantUnchanged: counts{lists: 2},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := newMemStore(nil)
			store.noHead = tt.noHead
			keys := tt.build(store)
			store.put(setsPrefix+"s.yaml", setNaming("key-s", keys...))

			src := newSource(t, store, nil)

			events, err := pass(t, src)
			require.NoError(t, err)
			require.Equal(t, []flagsource.Kind{flagsource.KindSet, flagsource.KindPass}, kinds(events))
			assert.Len(t, events[0].Files, len(keys))
			assert.Equal(t, tt.wantFirst, store.counts())

			before := store.counts()

			events, err = pass(t, src)
			require.NoError(t, err)
			assert.Equal(t, []flagsource.Kind{flagsource.KindPass}, kinds(events))
			assert.Equal(t, tt.wantUnchanged, store.counts().since(before))
		})
	}
}

// A folder with thousands of foreign keys is listed for at most two pages. The wanted keys that the pages did not show
// are asked for one by one, and the folder is remembered: the next pass goes straight to the requests for the keys.
func TestSource_Poll_FlagFilesOutsideTheSources_BoundedPages(t *testing.T) {
	t.Parallel()

	store := newMemStore(nil)

	for i := range 5000 {
		store.put(fmt.Sprintf("flags/foreign-%05d.yaml", i), flagFile(1))
	}

	// the wanted keys sort after the foreign ones: the two pages (2,000 keys) do not reach them
	keys := []string{"flags/wanted-1.yaml", "flags/wanted-2.yaml", "flags/wanted-3.yaml"}
	for _, key := range keys {
		store.put(key, flagFile(2))
	}

	store.put(setsPrefix+"s.yaml", setNaming("key-s", keys...))

	src := newSource(t, store, nil)

	events, err := pass(t, src)
	require.NoError(t, err)
	require.Equal(t, []flagsource.Kind{flagsource.KindSet, flagsource.KindPass}, kinds(events))
	assert.Len(t, events[0].Files, 3)
	assert.Equal(
		t,
		counts{lists: 3, heads: 3, gets: 4},
		store.counts(),
		"the source, two pages of the folder, three keys",
	)

	before := store.counts()

	events, err = pass(t, src)
	require.NoError(t, err)
	assert.Equal(t, []flagsource.Kind{flagsource.KindPass}, kinds(events))
	assert.Equal(t, counts{lists: 1, heads: 3}, store.counts().since(before), "the folder is not listed again")

	// a pass in which no flag set file names a key in the folder makes the relay forget it
	store.put(setsPrefix+"s.yaml", setNaming("key-s"))

	_, err = pass(t, src)
	require.NoError(t, err)

	store.put(setsPrefix+"s.yaml", setNaming("key-s", keys...))

	before = store.counts()

	_, err = pass(t, src)
	require.NoError(t, err)
	assert.Equal(t, counts{lists: 3, heads: 3, gets: 4}, store.counts().since(before),
		"the folder was forgotten with the last flag set file that named it: it is listed again, two pages, and falls "+
			"back again (the set file and the three flag files are read again)")
}

// The listing of a folder stops when every wanted key was seen. A key that the pages did not show, while the listing
// did not end, is asked for alone: it may be further on.
func TestSource_Poll_FlagFilesOutsideTheSources_EndsEarly(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		other      string
		wantKinds  []flagsource.Kind
		wantCounts counts
	}{
		{
			name:       "every wanted key is on the first page",
			wantKinds:  []flagsource.Kind{flagsource.KindSet, flagsource.KindPass},
			wantCounts: counts{lists: 2},
		},
		{
			name:       "a wanted key that the pages do not show",
			other:      setNaming("key-t", "flags/a.yaml", "flags/gone.yaml"),
			wantKinds:  []flagsource.Kind{flagsource.KindSet, flagsource.KindUnreadable, flagsource.KindPass},
			wantCounts: counts{lists: 3, heads: 1},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := newMemStore(nil)
			store.pageSize = 2

			for _, key := range []string{"flags/a.yaml", fileB} {
				store.put(key, flagFile(1))
			}

			for i := range 10 {
				store.put(fmt.Sprintf("flags/z-%d.yaml", i), flagFile(1))
			}

			store.put(setsPrefix+"s.yaml", setNaming("key-s", "flags/a.yaml", fileB))

			if tt.other != "" {
				store.put(setsPrefix+"t.yaml", tt.other)
			}

			src := newSource(t, store, func(c *polling.Config) { c.Concurrency = 1 })

			events, err := pass(t, src)
			require.NoError(t, err)
			require.Equal(t, tt.wantKinds, kinds(events))
			assert.Equal(t, tt.wantCounts.lists, store.lists.Load())
			assert.Equal(t, tt.wantCounts.heads, store.heads.Load())
		})
	}
}

// Flag files on two connections are grouped by connection: each connection is listed for its own folder.
func TestSource_Poll_FlagFilesOutsideTheSources_Connections(t *testing.T) {
	t.Parallel()

	first, second := newMemStore(nil), newMemStore(nil)
	flagFilesIn(first, "flags/", 5)
	flagFilesIn(second, "flags/", 5)

	var text strings.Builder

	text.WriteString("apiKeys: [key-s]\nflags:\n")

	for i := range 5 {
		fmt.Fprintf(
			&text,
			"  - {key: flags/f-%03d.yaml}\n  - {connection: %s, key: flags/f-%03d.yaml}\n",
			i,
			connOther,
			i,
		)
	}

	first.put(setsPrefix+"s.yaml", text.String())

	src := newTwoSources(t, first, second, []polling.SourceSpec{sourceSpec()})

	events, err := pass(t, src)
	require.NoError(t, err)
	require.Equal(t, []flagsource.Kind{flagsource.KindSet, flagsource.KindPass}, kinds(events))
	assert.Len(t, events[0].Files, 10)

	before1, before2 := first.counts(), second.counts()

	events, err = pass(t, src)
	require.NoError(t, err)
	assert.Equal(t, []flagsource.Kind{flagsource.KindPass}, kinds(events))
	assert.Equal(
		t,
		counts{lists: 2},
		first.counts().since(before1),
		"the source and the folder of the first connection",
	)
	assert.Equal(t, counts{lists: 1}, second.counts().since(before2), "the folder of the second connection")
}

// A prefix entry is one listing already: it covers its files, and nothing more is asked.
func TestSource_Poll_FlagFilesOutsideTheSources_PrefixEntry(t *testing.T) {
	t.Parallel()

	store := newMemStore(nil)
	flagFilesIn(store, "flags/", 20)
	store.put(setsPrefix+"s.yaml", "apiKeys: [key-s]\nflags:\n  - {prefix: flags/}\n")

	src := newSource(t, store, nil)

	events, err := pass(t, src)
	require.NoError(t, err)
	require.Equal(t, []flagsource.Kind{flagsource.KindSet, flagsource.KindPass}, kinds(events))
	assert.Len(t, events[0].Files, 20)

	before := store.counts()

	_, err = pass(t, src)
	require.NoError(t, err)
	assert.Equal(t, counts{lists: 2}, store.counts().since(before), "the source and the prefix")
}

// A key that a prefix entry of another flag set file covers is not asked for again, and a key outside every listing is.
func TestSource_Poll_FlagFilesOutsideTheSources_CoveredByAPrefix(t *testing.T) {
	t.Parallel()

	store := newMemStore(nil)
	keys := flagFilesIn(store, "flags/", 3)
	store.put("other/x.yaml", flagFile(9))
	store.put(setsPrefix+"a.yaml", setNaming("key-a", append(keys, "other/x.yaml")...))
	store.put(setsPrefix+"b.yaml", "apiKeys: [key-b]\nflags:\n  - {prefix: flags/}\n")

	src := newSource(t, store, nil)

	_, err := pass(t, src)
	require.NoError(t, err)

	before := store.counts()

	_, err = pass(t, src)
	require.NoError(t, err)
	assert.Equal(t, counts{lists: 2, heads: 1}, store.counts().since(before),
		"the source, the prefix of the second file, and one request for the key that nothing lists")
}

// A flag file written again with the same bytes moves the date of its flag set on every replica, whatever the way the
// store was asked: the date is the one of the listing, and it costs no read.
func TestSource_Poll_FlagFilesOutsideTheSources_SameBytesMoveTheDate(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		files int
	}{
		{name: "asked for with a listing of the folder", files: 3},
		{name: "asked for with one request", files: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			first := time.Date(2025, 3, 1, 10, 0, 0, 0, time.UTC)
			later := first.Add(time.Hour)

			store := newMemStore(nil)
			keys := flagFilesIn(store, "flags/", tt.files)
			store.put(setsPrefix+"s.yaml", setNaming("key-s", keys...))

			store.mu.Lock()
			store.modified[setsPrefix+"s.yaml"] = first

			for _, key := range keys {
				store.modified[key] = first
			}

			store.mu.Unlock()

			src := newSource(t, store, nil)

			events, err := pass(t, src)
			require.NoError(t, err)
			require.Equal(t, []flagsource.Kind{flagsource.KindSet, flagsource.KindPass}, kinds(events))

			before := store.counts()

			store.mu.Lock()
			store.modified[keys[0]] = later
			store.mu.Unlock()

			events, err = pass(t, src)
			require.NoError(t, err)
			require.Equal(t, []flagsource.Kind{flagsource.KindSet, flagsource.KindPass}, kinds(events),
				"one event, and no new generation for the consumer to build: the bytes are the same")
			assert.Equal(t, later, events[0].Files[0].Modified)
			assert.Zero(t, store.counts().since(before).gets, "no read: the marker did not move")
		})
	}
}

// A flag file that is gone between the listing and the read makes its own flag set file unreadable and nothing else.
func TestSource_Poll_FlagFilesOutsideTheSources_DeletedBetweenListAndRead(t *testing.T) {
	t.Parallel()

	store := newMemStore(nil)
	store.put(setsPrefix+"a.yaml", setNaming("key-a", flagFilesIn(store, "flags/a/", 3)...))
	store.put(setsPrefix+"b.yaml", setNaming("key-b", flagFilesIn(store, "flags/b/", 3)...))

	// the listing shows the key, the read does not find it
	store.ghost["flags/a/f-001.yaml"] = true

	src := newSource(t, store, nil)

	events, err := pass(t, src)
	require.NoError(t, err)
	require.Equal(
		t,
		[]flagsource.Kind{flagsource.KindUnreadable, flagsource.KindSet, flagsource.KindPass},
		kinds(events),
	)
	assert.Equal(t, flagsource.Ref{Connection: connSrc, Key: setsPrefix + "a.yaml"}, events[0].Set)
	assert.Equal(t, flagsource.ReasonNotFound, events[0].Reason)
	assert.Equal(t, flagsource.Ref{Connection: connSrc, Key: setsPrefix + "b.yaml"}, events[1].Set)
}

// The limit of requests of a connection counts the requests for the folders, and a refused listing is a problem of the
// flag set files that need it only: they are unreadable for the pass, like a refused read.
func TestSource_Poll_FlagFilesOutsideTheSources_RateLimited(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// perSecond is the number of requests the connection allows in the pass
		perSecond int
		wantLists int64
		wantGets  int64
	}{
		{name: "the first page of the folder is refused", perSecond: 2, wantLists: 1, wantGets: 1},
		{name: "the second page of the folder is refused", perSecond: 3, wantLists: 2, wantGets: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := newMemStore(nil)
			store.pageSize = 2

			keys := flagFilesIn(store, "flags/", 3)
			store.put(setsPrefix+"s.yaml", setNaming("key-s", keys...))

			now := time.Date(2025, 6, 15, 12, 0, 0, 0, time.UTC)
			limited, lister := ratelimit.Wrap(connSrc, tt.perSecond, store, store, func() time.Time { return now })

			src, err := polling.New(&polling.Config{
				Backends:    map[string]polling.Backend{connSrc: {Store: limited, Lister: lister}},
				Sources:     []polling.SourceSpec{sourceSpec()},
				Concurrency: 1,
			})
			require.NoError(t, err)

			events, err := pass(t, src)
			require.NoError(t, err)
			require.Equal(t, []flagsource.Kind{flagsource.KindUnreadable, flagsource.KindPass}, kinds(events))
			assert.Equal(t, flagsource.ReasonUnavailable, events[0].Reason)
			assert.Equal(t, counts{lists: tt.wantLists, gets: tt.wantGets}, store.counts())
			assert.Positive(t, limited.Refused())
		})
	}
}

var _ objectstore.Lister = (*memStore)(nil)

// A folder that needed a request for each key is listed again after ten passes: one that shrank goes back to one list.
func TestSource_Poll_FlagFilesOutsideTheSources_FolderRecovers(t *testing.T) {
	t.Parallel()

	store := newMemStore(nil)

	foreign := make([]string, 0, 3000)

	for i := range 3000 {
		key := fmt.Sprintf("flags/foreign-%05d.yaml", i)
		foreign = append(foreign, key)

		store.put(key, flagFile(1))
	}

	keys := []string{"flags/wanted-1.yaml", "flags/wanted-2.yaml", "flags/wanted-3.yaml"}
	for _, key := range keys {
		store.put(key, flagFile(2))
	}

	store.put(setsPrefix+"s.yaml", setNaming("key-s", keys...))

	src := newSource(t, store, nil)

	_, err := pass(t, src)
	require.NoError(t, err)
	assert.Equal(t, counts{lists: 3, heads: 3, gets: 4}, store.counts(), "pass 1: the source, two pages, three keys")

	for _, key := range foreign {
		store.remove(key)
	}

	for round := 2; round <= 11; round++ {
		before := store.counts()

		_, err = pass(t, src)
		require.NoError(t, err)

		want := counts{lists: 1, heads: 3}
		if round == 11 {
			want = counts{lists: 2}
		}

		assert.Equal(t, want, store.counts().since(before), "pass %d", round)
	}

	before := store.counts()

	_, err = pass(t, src)
	require.NoError(t, err)
	assert.Equal(t, counts{lists: 2}, store.counts().since(before), "pass 12: the folder stays on one list")
}

// A folder whose flag set files wait in the backoff of a missing file is not forgotten: when the wait ends it is asked
// for by key, not paged through again.
func TestSource_Poll_FlagFilesOutsideTheSources_BackoffKeepsTheFolder(t *testing.T) {
	t.Parallel()

	store := newMemStore(nil)

	for i := range 3000 {
		store.put(fmt.Sprintf("flags/foreign-%05d.yaml", i), flagFile(1))
	}

	store.put(setsPrefix+"s.yaml", setNaming("key-s", "flags/missing-1.yaml", "flags/missing-2.yaml"))

	src := newSource(t, store, nil)

	_, err := pass(t, src)
	require.NoError(t, err)
	assert.Equal(t, counts{lists: 3, heads: 2, gets: 1}, store.counts(), "pass 1: the source, two pages, two keys")

	for round := 2; round <= 12; round++ {
		before := store.counts()

		_, err = pass(t, src)
		require.NoError(t, err)

		got := store.counts().since(before)
		assert.EqualValues(t, 1, got.lists, "pass %d: the source only, never the folder", round)
		assert.Contains(t, []int64{0, 2}, got.heads, "pass %d", round)
	}
}

// Only the keys of the folder itself are listed: a folder with large sub-folders costs one page, with no request for
// a key. A wanted key at the root of the bucket lists the keys of the root only.
func TestSource_Poll_FlagFilesOutsideTheSources_FolderListHasNoSubFolders(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		dir   string
		below string
	}{
		{name: "a folder", dir: "flags/", below: "flags/sub-%d/"},
		{name: "the root of the bucket", dir: "", below: "deep-%d/"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := newMemStore(nil)

			for i := range 5000 {
				store.put(fmt.Sprintf(tt.below, i%50)+fmt.Sprintf("k-%05d.yaml", i), flagFile(1))
			}

			keys := []string{tt.dir + "w-1.yaml", tt.dir + "w-2.yaml", tt.dir + "w-3.yaml"}
			for _, key := range keys {
				store.put(key, flagFile(2))
			}

			store.put(setsPrefix+"s.yaml", setNaming("key-s", keys...))

			src := newSource(t, store, nil)

			events, err := pass(t, src)
			require.NoError(t, err)
			require.Equal(t, []flagsource.Kind{flagsource.KindSet, flagsource.KindPass}, kinds(events))
			assert.Len(t, events[0].Files, 3)
			assert.Equal(t, counts{lists: 2, gets: 4}, store.counts(), "the source and one page of the folder")
			assert.Equal(t, 1, store.listsOf(tt.dir), "the folder page")

			before := store.counts()

			_, err = pass(t, src)
			require.NoError(t, err)
			assert.Equal(t, counts{lists: 2}, store.counts().since(before))
		})
	}
}

// A missing bucket answers a HEAD with a bare 404, like a missing key. The relay asks once with a list, which names
// the bucket: the flag set file that names a key in it is unreadable with the store error, not told "the file is
// missing", and the rest of the connection costs no more requests in the pass.
func TestSource_Poll_FlagFilesOutsideTheSources_MissingBucket(t *testing.T) {
	t.Parallel()

	first, second := newMemStore(nil), newMemStore(nil)
	second.missingBucket = true

	var text strings.Builder

	text.WriteString("apiKeys: [key-s]\nflags:\n")

	for i := range 4 {
		fmt.Fprintf(&text, "  - {connection: %s, key: dir%d/f.yaml}\n", connOther, i)
	}

	first.put(setsPrefix+"s.yaml", text.String())

	src := newTwoSources(t, first, second, []polling.SourceSpec{sourceSpec()})

	events, err := pass(t, src)
	require.NoError(t, err)
	require.Equal(t, []flagsource.Kind{flagsource.KindUnreadable, flagsource.KindPass}, kinds(events))
	assert.NotEqual(t, flagsource.ReasonNotFound, events[0].Reason, "a store error, not a missing file")
	assert.Equal(t, counts{lists: 1, heads: 1, gets: 4}, second.counts(),
		"one HEAD, one list that names the bucket, and a read of each key for the reason; no other HEAD or list")
}
