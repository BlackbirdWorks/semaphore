package polling_test

import (
	"context"
	"fmt"
	"math"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/polling"
	"github.com/blackbirdworks/semaphore/internal/manifestreader"
)

const otherFile = "other.yaml"

// changing is a store whose object has other bytes each time it is read, as a file that a writer still writes.
type changing struct {
	manifestreader.NoLifecycle

	inner *memStore
	key   string
	reads atomic.Int64
}

func (c *changing) Get(ctx context.Context, req manifestreader.GetRequest) (manifestreader.Object, error) {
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
				s.failListAfter, s.failErr = 1, &manifestreader.FetchError{
					Err: errDown, Reason: manifestreader.ReasonDenied,
				}
			},
			wantDetail: "refuses to list",
		},
		{
			name:  "a prefix that the store can not list now",
			files: map[string]string{setsPrefix + "a.yaml": "flags:\n  - {prefix: flags/team/}\n"},
			after: func(s *memStore) {
				s.failListAfter, s.failErr = 1, &manifestreader.FetchError{
					Err: errDown, Reason: manifestreader.ReasonError, Retryable: true,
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

	assert.Less(t, store.listsOf("elsewhere/a.yaml"), 8, "the look is spread out")
	assert.Positive(t, store.listsOf("elsewhere/a.yaml"))
	assert.Zero(t, store.getsOf("elsewhere/a.yaml"), "the listing says that it is missing: it is never read")

	// the flag set file changes: the next pass looks again
	before := store.listsOf("elsewhere/a.yaml")

	store.put(setsPrefix+"a.yaml", "# changed\nflags:\n  - {key: elsewhere/a.yaml}\n")

	_, err := pass(t, src)
	require.NoError(t, err)
	assert.Equal(t, before+1, store.listsOf("elsewhere/a.yaml"))
}

func TestSource_Run_JitterAndStartPhase(t *testing.T) {
	t.Parallel()

	tests := []struct {
		jitter func() float64
		name   string
		want   time.Duration
	}{
		{name: "a value of the middle", jitter: func() float64 { return 0.5 }, want: 2500 * time.Millisecond},
		{name: "a value above one", jitter: func() float64 { return 7 }, want: 5 * time.Second},
		{name: "not a number", jitter: math.NaN},
		{name: "a negative value", jitter: func() float64 { return -1 }},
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

			// the first wait is the start phase: a part of the interval, never over the cap of five seconds; a value
			// that is no use gives no phase, and the pass runs at once
			if tt.want != 0 {
				assert.InDelta(t, tt.want.Seconds(), (<-sched.waits).Seconds(), 0.01)

				sched.release <- struct{}{}
			}

			// then a pass, and the interval spread by the jitter, inside its bounds
			wait := <-sched.waits
			assert.GreaterOrEqual(t, wait, 48*time.Second)
			assert.LessOrEqual(t, wait, 72*time.Second)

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

// The default scheduler waits on a timer and ends with its context or a nudge.
func TestSource_Run_TimerScheduler(t *testing.T) {
	t.Parallel()

	store := newMemStore(map[string]string{fileA: flagFile(1), setsPrefix + "a.yaml": setA})
	src := newSource(t, store, func(c *polling.Config) { c.DisableJitter = true })

	run := start(t, src)

	// the first pass runs at once; the source then waits a minute on the real timer, which a nudge ends
	require.Eventually(t, func() bool { return src.Stats().Passes == 1 }, 5*time.Second, time.Millisecond)

	assert.True(t, src.Nudge())
	require.Eventually(t, func() bool { return src.Stats().Passes == 2 }, 5*time.Second, time.Millisecond)

	run.stop(t)
}

// The flag set of the bootstrap file is sent as a flag set file whose content is the section: nothing is read from a
// store for it, its flag files are listed and read like the ones of any flag set file, and what changes below its
// prefix
// is sent again.
func TestSource_Poll_DefaultFlagSet(t *testing.T) {
	t.Parallel()

	store := newMemStore(
		map[string]string{fileA: flagFile(1), "flags/b.yaml": flagFile(2), otherFile: flagFile(3)},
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
	assert.Contains(t, string(set.Bytes), "name: default")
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
