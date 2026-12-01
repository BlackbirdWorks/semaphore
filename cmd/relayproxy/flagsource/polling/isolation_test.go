package polling_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/polling"
)

const connB = "bucket-b"

func twoBuckets(t *testing.T, storeA, storeB *memStore) *polling.Source {
	t.Helper()

	src, err := polling.New(&polling.Config{
		Backends: map[string]polling.Backend{
			connSrc: {Store: storeA, Lister: storeA},
			connB:   {Store: storeB, Lister: storeB},
		},
		Sources: []polling.SourceSpec{
			{Connection: connSrc, Prefix: setsPrefix}, {Connection: connB, Prefix: setsPrefix},
		},
		Concurrency: 2,
	})
	require.NoError(t, err)

	return src
}

func passEvent(t *testing.T, events []flagsource.Event) flagsource.Event {
	t.Helper()

	require.NotEmpty(t, events)

	last := events[len(events)-1]
	require.Equal(t, flagsource.KindPass, last.Kind)

	return last
}

func TestSource_Poll_OneBucketDownDoesNotStopTheOthers(t *testing.T) {
	t.Parallel()

	storeA := newMemStore(map[string]string{fileA: flagFile(1), setsPrefix + "a.yaml": setA})
	storeB := newMemStore(map[string]string{fileB: flagFile(2), setsPrefix + "b.yaml": setB})
	src := twoBuckets(t, storeA, storeB)

	events, err := pass(t, src)
	require.NoError(t, err)
	assert.Equal(t, []flagsource.Kind{flagsource.KindSet, flagsource.KindSet, flagsource.KindPass}, kinds(events))
	assert.Empty(t, passEvent(t, events).Incomplete)

	storeB.failList = true
	storeB.failErr = &objectstore.FetchError{Err: errDown, Reason: objectstore.ReasonError, Retryable: true}

	for i := range 3 {
		storeA.put(fileA, flagFile(10+i))

		events, err = pass(t, src)
		require.ErrorIs(t, err, polling.ErrPass, "a pass that failed in part is reported")

		assert.Equal(t, []flagsource.Kind{flagsource.KindSet, flagsource.KindPass}, kinds(events),
			"the changes of A are delivered, B is neither gone nor sent again")
		assert.Equal(t, flagsource.Ref{Connection: connSrc, Key: setsPrefix + "a.yaml"}, events[0].Set)

		end := passEvent(t, events)
		assert.Equal(t, []flagsource.Ref{events[0].Set}, end.Present, "the flag sets of B are not in the present list")
		require.Len(t, end.Incomplete, 1)
		assert.Equal(t, flagsource.Scope{Connection: connB, Prefix: setsPrefix}, end.Incomplete[0].Scope)
		assert.Equal(t, flagsource.ReasonUnavailable, end.Incomplete[0].Reason)
	}

	stats := src.Stats()
	assert.Contains(t, stats.LastError, "cannot list")
	assert.Equal(t, uint64(4), stats.Passes)

	// B is back with a change
	storeB.failList = false
	storeB.put(fileB, flagFile(20))

	events, err = pass(t, src)
	require.NoError(t, err)
	require.Equal(t, []flagsource.Kind{flagsource.KindSet, flagsource.KindPass}, kinds(events))
	assert.Equal(t, flagsource.Ref{Connection: connB, Key: setsPrefix + "b.yaml"}, events[0].Set)
	assert.Empty(t, passEvent(t, events).Incomplete)
	assert.Len(t, passEvent(t, events).Present, 2)
}

func TestSource_Poll_FlagFileOnADownConnection(t *testing.T) {
	t.Parallel()

	// a flag set file of A names a flag file of B, and one of its own
	storeA := newMemStore(map[string]string{
		fileA:                 flagFile(1),
		setsPrefix + "x.yaml": "apiKeys: [kx]\nflags:\n  - {key: flags/b.yaml, connection: " + connB + "}\n",
		setsPrefix + "a.yaml": setA,
	})
	storeB := newMemStore(map[string]string{fileB: flagFile(2)})
	src := twoBuckets(t, storeA, storeB)

	events, err := pass(t, src)
	require.NoError(t, err)
	assert.Equal(t, []flagsource.Kind{flagsource.KindSet, flagsource.KindSet, flagsource.KindPass}, kinds(events))

	storeB.failGet = true
	storeB.put(fileB, flagFile(3))
	storeA.put(fileA, flagFile(7))

	events, err = pass(t, src)
	require.ErrorIs(t, err, polling.ErrPass)

	byKey := map[string]flagsource.Event{}

	for _, event := range events {
		byKey[event.Set.Key] = event
	}

	assert.Equal(t, flagsource.KindSet, byKey[setsPrefix+"a.yaml"].Kind, "a file on a good connection is applied")
	assert.Equal(t, flagsource.KindUnreadable, byKey[setsPrefix+"x.yaml"].Kind, "the file that names B is unreadable")
	assert.Equal(t, flagsource.ReasonUnavailable, byKey[setsPrefix+"x.yaml"].Reason)
	assert.Empty(t, passEvent(t, events).Incomplete, "every source was listed")
}

func TestSource_Poll_EverySourceDownSendsNothing(t *testing.T) {
	t.Parallel()

	storeA := newMemStore(map[string]string{setsPrefix + "a.yaml": setA})
	storeA.failList = true
	storeA.failErr = &objectstore.FetchError{Err: errDown, Reason: objectstore.ReasonError, Retryable: true}

	events, err := pass(t, newSource(t, storeA, nil))
	require.ErrorIs(t, err, polling.ErrPass)
	assert.Empty(t, events)
}

func TestSource_Poll_HostileKeysAreBounded(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		key  string
	}{
		{name: "a newline", key: "flags/a\nforged.yaml"},
		{name: "an escape", key: "flags/\x1b[31mred.yaml"},
		{name: "a long key", key: "flags/" + stringsRepeat("y", 900) + ".yaml"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := newMemStore(map[string]string{
				setsPrefix + "a.yaml": "apiKeys: [ka]\nflags:\n  - {key: \"" + escapeYAML(tt.key) + "\"}\n",
			})

			events, err := pass(t, newSource(t, store, nil))
			require.NoError(t, err)
			require.GreaterOrEqual(t, len(events), 2)
			assert.Equal(t, flagsource.KindUnreadable, events[0].Kind)
			assert.NotContains(t, events[0].Detail, "\n")
			assert.NotContains(t, events[0].Detail, "\x1b")
			assert.LessOrEqual(t, len(events[0].Detail), 400)
		})
	}
}

func stringsRepeat(text string, count int) string {
	out := make([]byte, 0, len(text)*count)
	for range count {
		out = append(out, text...)
	}

	return string(out)
}

// escapeYAML escapes what a double quoted YAML scalar needs.
func escapeYAML(text string) string {
	var out []byte

	for _, r := range text {
		switch r {
		case '\n':
			out = append(out, '\\', 'n')
		case 0x1b:
			out = append(out, '\\', 'e')
		default:
			out = append(out, string(r)...)
		}
	}

	return string(out)
}

func TestSource_Poll_CarriesTheModificationTimeOfTheStore(t *testing.T) {
	t.Parallel()

	setTime := time.Date(2025, 4, 1, 10, 0, 0, 0, time.UTC)
	fileTime := time.Date(2025, 4, 2, 10, 0, 0, 0, time.UTC)

	tests := []struct {
		name string
		set  string
	}{
		{name: "a flag file named by its key", set: setA},
		{name: "flag files named by a prefix", set: "apiKeys: [key-a]\nflags:\n  - {prefix: flags/}\n"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := newMemStore(map[string]string{fileA: flagFile(1), setsPrefix + "a.yaml": tt.set})
			store.modified[setsPrefix+"a.yaml"] = setTime
			store.modified[fileA] = fileTime

			src := newSource(t, store, func(c *polling.Config) {
				c.Sources = []polling.SourceSpec{{Connection: connSrc, Prefix: ""}}
			})

			events, err := pass(t, src)
			require.NoError(t, err)

			var set flagsource.Event

			for _, event := range events {
				if event.Kind == flagsource.KindSet && event.Set.Key == setsPrefix+"a.yaml" {
					set = event
				}
			}

			assert.Equal(t, setTime, set.Modified)
			require.Len(t, set.Files, 1)
			assert.Equal(t, fileTime, set.Files[0].Modified)
		})
	}
}

// Two flag set files name one missing flag file: when it exists and one of the files changed, it is read at once,
// although the other file waits for the end of its backoff.
func TestSource_Poll_DueReadBeatsDeferredRead(t *testing.T) {
	t.Parallel()

	const (
		flagX = "flags/x.yaml"
		twoOf = "apiKeys: [%s]\nflags:\n  - {key: " + flagX + "}\n"
	)

	store := newMemStore(map[string]string{
		setsPrefix + "one.yaml": fmt.Sprintf(twoOf, "k"), setsPrefix + "two.yaml": fmt.Sprintf(twoOf, "k"),
	})
	src := newSource(t, store, nil)

	// passes 1 to 3 ask in 1 and 3; the wait after 3 lasts until pass 7
	for range 4 {
		_, err := pass(t, src)
		require.NoError(t, err)
	}

	store.put(flagX, flagFile(1))
	store.put(setsPrefix+"two.yaml", fmt.Sprintf(twoOf, "k2"))

	events, err := pass(t, src)
	require.NoError(t, err)

	sets := map[string]flagsource.Kind{}
	for _, event := range events {
		sets[event.Set.Key] = event.Kind
	}

	assert.Equal(
		t,
		flagsource.KindSet,
		sets[setsPrefix+"two.yaml"],
		"the file that changed reads the flag file at once",
	)
}
