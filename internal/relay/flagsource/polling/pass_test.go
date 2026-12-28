package polling_test

import (
	"context"
	"fmt"
	"math"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/ratelimit"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/polling"
)

const otherFile = "other.yaml"

const emptySetFile = "flags: []\n"

var _ objectstore.Lister = (*memStore)(nil)

// changing is a store whose object has other bytes each time it is read, as a file that a writer still writes.
type changing struct {
	objectstore.NoLifecycle

	inner *memStore
	key   string
	reads atomic.Int64
}

func (c *changing) Get(ctx context.Context, req objectstore.GetRequest) (objectstore.Object, error) {
	obj, err := c.inner.Get(ctx, req)
	if err != nil {
		return obj, fmt.Errorf("get: %w", err)
	}

	if req.Key != c.key {
		return obj, nil
	}

	obj.Bytes = append(obj.Bytes, []byte(fmt.Sprintf("# %d\n", c.reads.Add(1)))...)

	return obj, nil
}

// An object that is read twice and differs between the reads is not used: the writer was still writing.
func TestSource_Poll_ReadTwice(t *testing.T) {
	t.Parallel()

	inner := newMemStore(map[string]string{fileA: flagFile(1), setsPrefix + "a.yaml": setA})
	store := &changing{inner: inner, key: fileA}

	src, err := polling.New(&polling.Config{
		Backends: map[string]polling.Backend{connSrc: {Store: store, Lister: inner, ReadTwice: true}},
		Sources:  []polling.SourceSpec{sourceSpec()},
	})
	require.NoError(t, err)

	events, err := pass(t, src)
	require.NoError(t, err)
	require.Equal(t, []flagsource.Kind{flagsource.KindUnreadable, flagsource.KindPass}, kinds(events))
	assert.Equal(t, flagsource.ReasonUnstable, events[0].Reason)
}

// The listing of a prefix of a flag set file that fails, or holds too many keys, is the problem of that file.
func TestSource_Poll_PrefixFailures(t *testing.T) {
	t.Parallel()

	many := map[string]string{setsPrefix + "a.yaml": "flags:\n  - {prefix: flags/many/}\n"}
	for i := range polling.MaxEntries + 1 {
		many[fmt.Sprintf("flags/many/f-%04d.yaml", i)] = flagFile(i)
	}

	tests := []struct {
		name       string
		files      map[string]string
		after      func(*memStore)
		wantDetail string
	}{
		{name: "a prefix with too many keys", files: many, wantDetail: "more than"},
		{
			name:  "a prefix that the store refuses to list",
			files: map[string]string{setsPrefix + "a.yaml": "flags:\n  - {prefix: flags/team/}\n"},
			after: func(s *memStore) {
				s.failListAfter, s.failErr = 1, &objectstore.FetchError{
					Err: errDown, Reason: objectstore.ReasonDenied,
				}
			},
			wantDetail: "refuses to list",
		},
		{
			name:  "a prefix that the store can not list now",
			files: map[string]string{setsPrefix + "a.yaml": "flags:\n  - {prefix: flags/team/}\n"},
			after: func(s *memStore) {
				s.failListAfter, s.failErr = 1, &objectstore.FetchError{
					Err: errDown, Reason: objectstore.ReasonError, Retryable: true,
				}
			},
			wantDetail: "cannot list a prefix now",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := newMemStore(tt.files)
			if tt.after != nil {
				tt.after(store)
			}

			src := newSource(t, store, func(c *polling.Config) { c.MaxObjects = 2000 })

			events, err := pass(t, src)
			require.NoError(t, err)
			require.Equal(t, []flagsource.Kind{flagsource.KindUnreadable, flagsource.KindPass}, kinds(events))
			assert.Contains(t, events[0].Detail, tt.wantDetail)
		})
	}
}

func TestSource_Poll_KeyProblems(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		key  string
		want string
	}{
		{name: "a slash first", key: "/flags/a.yaml", want: "slash"},
		{name: "a key that is too long", key: strings.Repeat("a", polling.MaxKeyBytes) + ".yaml", want: "longer than"},
		{name: "an empty element", key: "flags//a.yaml", want: "empty element"},
		{name: "a dot element", key: "flags/./a.yaml", want: ". or .. element"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			src := newSource(t, newMemStore(map[string]string{
				setsPrefix + "a.yaml": "flags:\n  - {key: \"" + tt.key + "\"}\n",
			}), nil)

			events, err := pass(t, src)
			require.NoError(t, err)
			require.Equal(t, flagsource.KindUnreadable, events[0].Kind)
			assert.Contains(t, events[0].Detail, tt.want)
		})
	}
}

// The listing of the source ignores what is not a flag set file, and a flag file that the listing shows to be absent is
// not asked for.
func TestSource_Poll_IgnoredAndAbsent(t *testing.T) {
	t.Parallel()

	store := newMemStore(map[string]string{
		setsPrefix + "a.yaml":      "flags:\n  - {key: flagsets/missing.yaml}\n",
		setsPrefix + "README.md":   "text",
		setsPrefix + ".hidden.yml": "x",
		setsPrefix + "dir/":        "",
	})
	src := newSource(t, store, nil)

	events, err := pass(t, src)
	require.NoError(t, err)
	require.Equal(t, []flagsource.Kind{flagsource.KindUnreadable, flagsource.KindPass}, kinds(events))
	assert.Equal(t, flagsource.ReasonNotFound, events[0].Reason)
	assert.Equal(t, 3, events[1].IgnoredCount)
	assert.Equal(t, 0, store.getsOf(setsPrefix+"missing.yaml"), "the listing covers the key and does not have it")
}

// A flag file that a flag set file names and that is not there is looked for again less and less often while the flag
// set
// file does not change, and at once when it does.
func TestSource_Poll_MissingFileBackoff(t *testing.T) {
	t.Parallel()

	store := newMemStore(map[string]string{setsPrefix + "a.yaml": "flags:\n  - {key: elsewhere/a.yaml}\n"})
	src := newSource(t, store, nil)

	for range 12 {
		_, err := pass(t, src)
		require.NoError(t, err)
	}

	assert.Less(t, store.headsOf("elsewhere/a.yaml"), 8, "the look is spread out")
	assert.Positive(t, store.headsOf("elsewhere/a.yaml"))
	assert.Zero(t, store.getsOf("elsewhere/a.yaml"), "the store says that it is missing: it is never read")

	// the flag set file changes: the next pass looks again
	before := store.headsOf("elsewhere/a.yaml")

	store.put(setsPrefix+"a.yaml", "# changed\nflags:\n  - {key: elsewhere/a.yaml}\n")

	_, err := pass(t, src)
	require.NoError(t, err)
	assert.Equal(t, before+1, store.headsOf("elsewhere/a.yaml"))
}

func TestSource_Run_JitterAndStartPhase(t *testing.T) {
	t.Parallel()

	tests := []struct {
		jitter    func() float64
		name      string
		wantFirst time.Duration
		wantNext  time.Duration
	}{
		{
			name: "a value of the middle", jitter: func() float64 { return 0.5 },
			wantFirst: 57500 * time.Millisecond, wantNext: time.Minute,
		},
		{
			name: "a value above one", jitter: func() float64 { return 7 },
			wantFirst: 67 * time.Second, wantNext: 72 * time.Second,
		},
		{name: "not a number", jitter: math.NaN, wantFirst: 48 * time.Second, wantNext: 48 * time.Second},
		{
			name: "a negative value", jitter: func() float64 { return -1 },
			wantFirst: 48 * time.Second, wantNext: 48 * time.Second,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			sched := newWaitScheduler()
			store := newMemStore(map[string]string{fileA: flagFile(1), setsPrefix + "a.yaml": setA})
			src := newSource(t, store, func(c *polling.Config) {
				c.Scheduler, c.Jitter, c.JitterFraction = sched, tt.jitter, 0.2
			})

			run := start(t, src)

			// the first pass runs at once; the wait after it is the spread interval less the start phase (a part of the
			// interval, never over the cap of five seconds), the ones after it are the spread interval
			assert.InDelta(t, tt.wantFirst.Seconds(), (<-sched.waits).Seconds(), 0.01)
			assert.Positive(t, store.counts().lists, "the source was read before the first wait")

			sched.release <- struct{}{}

			assert.InDelta(t, tt.wantNext.Seconds(), (<-sched.waits).Seconds(), 0.01)

			run.stop(t)
		})
	}
}

func TestSource_New_Refuses(t *testing.T) {
	t.Parallel()

	store := newMemStore(nil)

	tests := []struct {
		want     error
		backends map[string]polling.Backend
		name     string
		sources  []polling.SourceSpec
	}{
		{name: "an unknown connection", backends: map[string]polling.Backend{connSrc: {Store: store, Lister: store}},
			sources: []polling.SourceSpec{{Connection: "nope"}}, want: polling.ErrUnknownConnection},
		{name: "a connection that cannot list", backends: map[string]polling.Backend{connSrc: {Store: store}},
			sources: []polling.SourceSpec{{Connection: connSrc}}, want: polling.ErrNoLister},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, err := polling.New(&polling.Config{Backends: tt.backends, Sources: tt.sources})
			require.ErrorIs(t, err, tt.want)
		})
	}
}

// The default scheduler waits on a timer and ends with its context or a nudge. The test runs in a synctest bubble: the
// timer of the default scheduler is on the fake clock of the bubble, so a pass is counted only once the source is
// blocked on that timer, and no wall-clock time is involved.
func TestSource_Run_TimerScheduler(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		store := newMemStore(map[string]string{fileA: flagFile(1), setsPrefix + "a.yaml": setA})
		src := newSource(t, store, func(c *polling.Config) { c.DisableJitter = true })

		run := start(t, src)

		// the first pass runs at once; the source then waits a minute on the timer, which a nudge ends
		synctest.Wait()
		assert.EqualValues(t, 1, src.Stats().Passes)

		assert.True(t, src.Nudge())
		synctest.Wait()
		assert.EqualValues(t, 2, src.Stats().Passes)

		run.stop(t)
	})
}

// The flag set of the bootstrap file is sent as a flag set file whose content is the section: nothing is read from a
// store for it, its flag files are listed and read like the ones of any flag set file, and what changes below its
// prefix
// is sent again.
func TestSource_Poll_DefaultFlagSet(t *testing.T) {
	t.Parallel()

	store := newMemStore(
		map[string]string{fileA: flagFile(1), fileB: flagFile(2), otherFile: flagFile(3)},
	)

	def := &flagsource.SetFile{
		Name: flagsource.DefaultFlagSetName, APIKeys: []string{"key-a"},
		Flags: []flagsource.Entry{{Connection: connSrc, Prefix: "flags/"}, {Connection: connSrc, Key: otherFile}},
	}
	src := newSource(t, store, func(c *polling.Config) { c.Default = def })

	events, err := pass(t, src)
	require.NoError(t, err)
	require.Equal(t, []flagsource.Kind{flagsource.KindSet, flagsource.KindPass}, kinds(events))

	set := events[0]
	assert.Equal(t, flagsource.BootstrapRef(), set.Set)
	assert.Contains(t, string(set.Bytes), `"name":"default"`)
	assert.Equal(t, []flagsource.Ref{flagsource.BootstrapRef()}, events[1].Present)

	keys := make([]string, 0, len(set.Files))
	for _, file := range set.Files {
		keys = append(keys, file.Ref.Key)
	}

	assert.Equal(t, []string{fileA, "flags/b.yaml", otherFile}, keys, "in key order, the entries in order")
	assert.Equal(t, 0, store.getsOf(flagsource.BootstrapRef().Key), "no read of the flag set itself")

	// nothing changed: only the end of the pass
	events, err = pass(t, src)
	require.NoError(t, err)
	assert.Equal(t, []flagsource.Kind{flagsource.KindPass}, kinds(events))

	// a flag file changed, one was added below the prefix, one removed: each is a new version, live
	store.put(fileA, flagFile(10))

	events, err = pass(t, src)
	require.NoError(t, err)
	require.Equal(t, []flagsource.Kind{flagsource.KindSet, flagsource.KindPass}, kinds(events))
	assert.Equal(t, flagFile(10), string(events[0].Files[0].Bytes))

	store.put("flags/c.yaml", flagFile(4))
	store.remove("flags/b.yaml")

	events, err = pass(t, src)
	require.NoError(t, err)
	require.Equal(t, []flagsource.Kind{flagsource.KindSet, flagsource.KindPass}, kinds(events))
	assert.Len(t, events[0].Files, 3)

	// the section changes in a reload: the same section is no change, another is
	assert.False(t, src.SetDefault(def))
	assert.True(t, src.SetDefault(&flagsource.SetFile{
		Name: flagsource.DefaultFlagSetName, Flags: []flagsource.Entry{{Connection: connSrc, Key: otherFile}},
	}))

	events, err = pass(t, src)
	require.NoError(t, err)
	require.Equal(t, []flagsource.Kind{flagsource.KindSet, flagsource.KindPass}, kinds(events))
	assert.Len(t, events[0].Files, 1)

	// and the section removed: the flag set is gone
	assert.True(t, src.SetDefault(nil))

	events, err = pass(t, src)
	require.NoError(t, err)
	assert.Equal(t, []flagsource.Kind{flagsource.KindGone, flagsource.KindPass}, kinds(events))
	assert.Equal(t, flagsource.BootstrapRef(), events[0].Set)
}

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
	require.NoError(t, err, "a flag set file that was never read and meets the limit is left out of the pass")
	assert.Empty(t, passEvent(t, events).Incomplete, "its source is not incomplete")
	assert.Contains(t, kinds(events), flagsource.KindUnreadable, "the flag set file is reported as unreadable")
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

	_, _ = manyEntries.WriteString("flags:\n")

	for i := range polling.MaxEntries + 1 {
		fmt.Fprintf(&manyEntries, "  - {key: flags/f-%d.yaml}\n", i)
	}

	var manyPrefixes strings.Builder

	_, _ = manyPrefixes.WriteString("flags:\n")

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

// TestSource_Poll_AProblemStaysInItsFlagSet: whatever goes wrong with flag set A after it was read, flag set B of the
// same bucket takes its change in the same pass, and no source is incomplete.
func TestSource_Poll_AProblemStaysInItsFlagSet(t *testing.T) {
	t.Parallel()

	const (
		keyA = setsPrefix + "a.yaml"
		keyB = setsPrefix + "b.yaml"
	)

	var manyEntries strings.Builder

	_, _ = manyEntries.WriteString("apiKeys: [key-a]\nflags:\n")

	for i := range polling.MaxEntries + 1 {
		fmt.Fprintf(&manyEntries, "  - {key: flags/f-%d.yaml}\n", i)
	}

	tests := []struct {
		change         func(a, other *memStore)
		name           string
		wantReason     flagsource.Reason
		wantKind       flagsource.Kind
		wantAWithBytes bool
		wantAEvent     bool
	}{
		{
			name:       "the flag set file cannot be read now, after it was read once",
			change:     func(a, _ *memStore) { a.put(keyA, setA+"# changed\n"); a.flaky[keyA] = true },
			wantAEvent: true, wantKind: flagsource.KindUnreadable, wantReason: flagsource.ReasonUnavailable,
		},
		{
			name:       "the flag set file is not a flag set file",
			change:     func(a, _ *memStore) { a.put(keyA, "not: [a flag set") },
			wantAEvent: true, wantKind: flagsource.KindSet,
		},
		{
			name:       "a flag file is missing",
			change:     func(a, _ *memStore) { a.remove(fileA) },
			wantAEvent: true, wantKind: flagsource.KindUnreadable, wantReason: flagsource.ReasonNotFound,
			wantAWithBytes: true,
		},
		{
			name:       "a flag file is empty: a value the store never held, or an empty one",
			change:     func(a, _ *memStore) { a.put(fileA, "") },
			wantAEvent: true, wantKind: flagsource.KindUnreadable, wantReason: flagsource.ReasonEmpty,
			wantAWithBytes: true,
		},
		{
			name:       "a flag file is invalid",
			change:     func(a, _ *memStore) { a.put(fileA, "not a flag file: [") },
			wantAEvent: true, wantKind: flagsource.KindSet,
		},
		{
			name: "a flag file is on a connection that is down",
			change: func(a, other *memStore) {
				a.put(keyA, "apiKeys: [key-a]\nflags:\n  - {connection: "+connB+", key: flags/a.yaml}\n")
				other.put(fileA, flagFile(1))
				other.failGet = true
			},
			wantAEvent: true, wantKind: flagsource.KindUnreadable, wantReason: flagsource.ReasonUnavailable,
			wantAWithBytes: true,
		},
		{
			name:       "the flag set file is over its own limits",
			change:     func(a, _ *memStore) { a.put(keyA, manyEntries.String()) },
			wantAEvent: true, wantKind: flagsource.KindUnreadable, wantReason: flagsource.ReasonUnresolved,
			wantAWithBytes: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			storeA := newMemStore(map[string]string{keyA: setA, keyB: setB, fileA: flagFile(1), fileB: flagFile(2)})
			other := newMemStore(nil)
			src := twoBuckets(t, storeA, other)

			events, err := pass(t, src)
			require.NoError(t, err)
			require.Len(t, events, 3)

			tt.change(storeA, other)
			storeA.put(fileB, flagFile(3))

			//nolint:errcheck // test checks concurrency or faults; return error not under test
			events, _ = pass(t, src)

			end := passEvent(t, events)
			assert.Empty(t, end.Incomplete, "no source is incomplete")

			var gotA, gotB *flagsource.Event

			for i := range events {
				switch events[i].Set.Key {
				case keyA:
					gotA = &events[i]
				case keyB:
					gotB = &events[i]
				}
			}

			require.NotNil(t, gotB, "B takes its change in the same pass")
			require.Equal(t, flagsource.KindSet, gotB.Kind)
			require.Len(t, gotB.Files, 1)
			assert.Equal(t, flagFile(3), string(gotB.Files[0].Bytes))

			require.NotNil(t, gotA)
			assert.Equal(t, tt.wantKind, gotA.Kind)
			assert.Equal(t, tt.wantReason, gotA.Reason)
			assert.Equal(t, tt.wantAWithBytes, len(gotA.Bytes) > 0 && gotA.Kind == flagsource.KindUnreadable)
		})
	}
}

// TestSource_Poll_StoreErrorClass: each failure of the store has one class. A flag set file that fails in a way that a
// retry may fix keeps the claims that the consumer knows (none when it was never read), and a flag set file that fails
// in a way that no retry fixes claims nothing. Neither leaves its source incomplete.
func TestSource_Poll_StoreErrorClass(t *testing.T) {
	t.Parallel()

	const keyA = setsPrefix + "a.yaml"

	tests := []struct {
		setup         func(*memStore)
		name          string
		wantDetail    string
		wantReason    flagsource.Reason
		wantTransient bool
	}{
		{
			name: "a failure of the network, a 5xx", setup: func(s *memStore) { s.flaky[keyA] = true },
			wantReason: flagsource.ReasonUnavailable, wantTransient: true,
			wantDetail: "the store could not be read now (error)",
		},
		{
			name: "access denied", setup: func(s *memStore) { s.denied[keyA] = true },
			wantReason: flagsource.ReasonRefused, wantDetail: "the store refuses the object (denied)",
		},
		{
			name:       "the object is gone between the listing and the read",
			setup:      func(s *memStore) { s.ghost[keyA] = true },
			wantReason: flagsource.ReasonNotFound, wantDetail: "the object does not exist",
		},
		{
			name: "the object is empty", setup: func(s *memStore) { s.put(keyA, "") },
			wantReason: flagsource.ReasonEmpty, wantDetail: "the object is empty",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := newMemStore(map[string]string{keyA: setA, fileA: flagFile(1)})
			tt.setup(store)

			src := newSource(t, store, nil)
			//nolint:errcheck // test checks concurrency or faults; return error not under test
			events, _ := pass(t, src)
			end := passEvent(t, events)

			assert.Empty(t, end.Incomplete)
			require.Len(t, events, 2)
			assert.Equal(t, flagsource.KindUnreadable, events[0].Kind)
			assert.Equal(t, tt.wantReason, events[0].Reason)
			assert.Empty(t, events[0].Bytes, "no claims")
			assert.Equal(t, tt.wantTransient, events[0].Reason.Transient())
			assert.NotContains(t, events[0].Detail, errDown.Error(), "the text of the store error is not in the status")
			assert.NotContains(t, events[0].Detail, "the last version is kept", "nothing was served: nothing is kept")
			assert.Equal(t, tt.wantDetail, events[0].Detail)
		})
	}
}
