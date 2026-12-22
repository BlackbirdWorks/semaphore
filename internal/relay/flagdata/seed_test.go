package flagdata_test

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagdata"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
)

// generationOf runs a consumer on the events and returns the last generation it offered to the cache directory.
func generationOf(t *testing.T, events ...flagsource.Event) *flagdata.Generation {
	t.Helper()

	var last *flagdata.Generation

	clk := newFakeClock()
	cons := flagdata.New(&flagdata.Config{
		Applier: &recorder{}, Now: clk.Now,
		OnGeneration: func(gen *flagdata.Generation) { last = gen },
	})

	for i := range events {
		cons.Handle(context.Background(), &events[i])
	}

	require.NotNil(t, last)

	return last
}

func restoredOf(gen *flagdata.Generation) *flagdata.Restored {
	objects := make([][]byte, 0, len(gen.Objects))
	for _, obj := range gen.Objects {
		objects = append(objects, obj.Bytes)
	}

	return &flagdata.Restored{ETag: gen.ETag, Document: gen.Document, Objects: objects}
}

func TestConsumer_OnGeneration(t *testing.T) {
	t.Parallel()

	gen := generationOf(t,
		setEvent(setOne, setNoName, map[string]string{fileA: flagFile(1)}), pass(setOne),
	)

	assert.Equal(t, uint64(1), gen.Number)
	assert.Equal(t, uint64(1), gen.Revision)
	assert.NotEmpty(t, gen.ETag)
	assert.NotEmpty(t, gen.Document)
	assert.Len(t, gen.Objects, 2, "the flag file and the flag set document")

	kinds := make([]string, 0, len(gen.Objects))
	for _, obj := range gen.Objects {
		kinds = append(kinds, obj.Kind)
		assert.NotEmpty(t, obj.Bytes)
	}

	slices.Sort(kinds)
	assert.Equal(t, []string{"flagSets", "flags"}, kinds)
}

// A restored state serves at once, keeps the generation for unchanged content, moves it for changed content, and
// decides nothing about who owns a name or a key: the first pass decides the claims as a start without a cache does.
func TestConsumer_Seed(t *testing.T) {
	t.Parallel()

	one := setEvent(setOne, setNoName, map[string]string{fileA: flagFile(1)})
	restored := restoredOf(generationOf(t, one, pass(setOne)))

	t.Run("the restored content is served at once", func(t *testing.T) {
		t.Parallel()

		rig := newRig(t)
		rig.cons.Seed(restored)

		contents := rig.rec.all()
		require.Len(t, contents, 1)
		assert.Equal(t, uint64(1), contents[0].Generation)
		assert.Len(t, contents[0].Objects, 2)
		assert.Equal(t, uint64(1), rig.cons.Status().Generation)
		assert.False(
			t,
			rig.cons.Status().Ready,
			"a restored state is served at once, and is no first pull: the disk may be partial",
		)
		assert.Equal(t, 1, rig.cons.Status().Unconfirmed, "the restored flag set is not confirmed by a source yet")
	})

	t.Run(
		"a restored flag set whose place cannot be listed stays, and is counted as not confirmed",
		func(t *testing.T) {
			t.Parallel()

			rig := newRig(t)
			rig.cons.Seed(restored)

			down := pass()
			down.Incomplete = []flagsource.Incomplete{
				{Scope: flagsource.Scope{Connection: connSrc}, Reason: flagsource.ReasonUnavailable, Detail: textDown},
			}
			rig.feed(down)

			status := rig.cons.Status()
			assert.Equal(t, uint64(1), status.Generation, "the restored generation is not replaced by an empty one")
			assert.Equal(t, 1, status.FlagSets)
			assert.Equal(t, 1, status.Unconfirmed)
			assert.Len(t, rig.rec.all(), 1)
			assert.Len(t, status.Incomplete, 1)
			assert.Empty(t, status.Invalid, "a restored flag set that is kept is no problem of a file")

			// every place is listed and the flag set file is not there: it goes
			rig.feed(pass())

			status = rig.cons.Status()
			assert.Equal(t, uint64(2), status.Generation)
			assert.Equal(t, 0, status.FlagSets)
			assert.Equal(t, 0, status.Unconfirmed)
		},
	)

	t.Run(
		"a restored flag set whose place is listed without it goes, whatever other place is down",
		func(t *testing.T) {
			t.Parallel()

			rig := newRig(t)
			rig.cons.Seed(restored)

			other := pass()
			other.Incomplete = []flagsource.Incomplete{
				{Scope: downScope(), Reason: flagsource.ReasonUnavailable, Detail: textDown},
			}
			rig.feed(other)

			status := rig.cons.Status()
			assert.Equal(t, uint64(2), status.Generation)
			assert.Equal(t, 0, status.FlagSets)
			assert.Equal(t, 0, status.Unconfirmed)
			assert.Len(t, status.Incomplete, 1)
		},
	)

	t.Run("a source confirms the restored flag set", func(t *testing.T) {
		t.Parallel()

		rig := newRig(t)
		rig.cons.Seed(restored)

		down := pass(setOne)
		down.Incomplete = []flagsource.Incomplete{
			{Scope: downScope(), Reason: flagsource.ReasonUnavailable, Detail: textDown},
		}
		rig.feed(one, down)

		status := rig.cons.Status()
		assert.Equal(t, uint64(1), status.Generation)
		assert.Equal(t, 1, status.FlagSets)
		assert.Equal(t, 0, status.Unconfirmed)
	})

	t.Run("a restored state is ready when the sources reported, not before", func(t *testing.T) {
		t.Parallel()

		rig := newRig(t)
		rig.cons.Seed(restored)

		waiting := pass(setOne)
		waiting.Waiting = []flagsource.Scope{downScope()}
		waiting.Incomplete = []flagsource.Incomplete{
			{
				Scope:  downScope(),
				Reason: flagsource.ReasonUnavailable,
				Detail: "the first look at the place has not ended",
			},
		}
		rig.feed(one, waiting)
		assert.False(t, rig.cons.Status().Ready)
		assert.Equal(t, 1, rig.cons.Status().FlagSets, "the restored flag set is served meanwhile")

		rig.feed(pass(setOne))
		assert.True(t, rig.cons.Status().Ready)
	})

	t.Run("the first pass with the same content makes no generation", func(t *testing.T) {
		t.Parallel()

		rig := newRig(t)
		rig.cons.Seed(restored)
		rig.feed(one, pass(setOne))

		assert.Len(t, rig.rec.all(), 1)
		assert.Equal(t, uint64(1), rig.cons.Status().Generation)
		assert.True(t, rig.cons.Status().Ready)
	})

	t.Run("the first pass with other content goes above the restored generation", func(t *testing.T) {
		t.Parallel()

		rig := newRig(t)
		rig.cons.Seed(restored)
		rig.feed(setEvent(setOne, setNoName, map[string]string{fileA: flagFile(2)}), pass(setOne))

		contents := rig.rec.all()
		require.Len(t, contents, 2)
		assert.Equal(t, uint64(2), contents[1].Generation)
	})

	t.Run("a flag set file that is unusable in the first pass keeps the restored version", func(t *testing.T) {
		t.Parallel()

		rig := newRig(t)
		rig.cons.Seed(restored)
		rig.feed(unreadable("the store is refusing"), pass(setOne))

		status := rig.cons.Status()
		assert.Equal(t, 1, status.FlagSets)
		assert.True(t, invalid(t, &status, setOne).KeptPrevious)
	})

	t.Run("the restored state never decides a claim", func(t *testing.T) {
		t.Parallel()

		const rival = "apiKeys: [key-a]\nflags:\n  - {key: flags/b.yaml}\n"

		rig := newRig(t)
		rig.cons.Seed(restored)

		// both files name the flag set of the restored state and its key: as at a start without a cache, the order decides
		rig.feed(
			setEvent(setOne, setNoName, map[string]string{fileA: flagFile(1)}),
			setEvent(setTwo, rival, map[string]string{fileB: flagFile(2)}),
			pass(setOne, setTwo),
		)

		status := rig.cons.Status()
		assert.Len(t, status.Invalid, 1)
		assert.Equal(t, 1, status.FlagSets)
		assert.Contains(t, invalid(t, &status, setTwo).Reason, "is claimed by src/"+setOne)
	})

	t.Run("a state that lacks an object is not served", func(t *testing.T) {
		t.Parallel()

		rig := newRig(t)
		rig.cons.Seed(
			&flagdata.Restored{ETag: restored.ETag, Document: restored.Document, Objects: restored.Objects[:1]},
		)

		assert.Empty(t, rig.rec.all())
		assert.Equal(t, uint64(0), rig.cons.Status().Generation)
	})

	t.Run("a manifest that does not decode is not served", func(t *testing.T) {
		t.Parallel()

		rig := newRig(t)
		rig.cons.Seed(&flagdata.Restored{Document: []byte("not: [a manifest")})

		assert.Empty(t, rig.rec.all())
	})
}

func TestConsumer_Await(t *testing.T) {
	t.Parallel()

	rig := newRig(t)

	// no pass yet: a wait that ends with its context says why
	ctx, cancel := context.WithTimeout(t.Context(), time.Millisecond)
	defer cancel()

	require.ErrorIs(t, rig.cons.Await(ctx, 1), context.DeadlineExceeded)

	// nothing to wait for
	require.NoError(t, rig.cons.Await(t.Context(), 0))

	done := make(chan error, 1)
	go func() { done <- rig.cons.Await(t.Context(), 2) }()

	rig.feed(pass(), pass())

	require.NoError(t, <-done)
	assert.Equal(t, uint64(2), rig.cons.Status().PassesSeen)
}

// A pass that cannot be turned into a generation (more objects than the limit) leaves the generation that served, says
// why in the status, and the next good pass clears it.
func TestConsumer_FailedPass(t *testing.T) {
	t.Parallel()

	clk := newFakeClock()
	rec := &recorder{}
	cons := flagdata.New(&flagdata.Config{Applier: rec, Now: clk.Now, MaxObjects: 2})

	feed := func(events ...flagsource.Event) {
		for i := range events {
			cons.Handle(context.Background(), &events[i])
		}
	}

	feed(setEvent(setOne, setNoName, map[string]string{fileA: flagFile(1)}), pass(setOne))
	require.Equal(t, uint64(1), cons.Status().Generation)

	feed(
		setEvent(setOne, setNoName, map[string]string{fileA: flagFile(1)}),
		setEvent(setTwo, "apiKeys: [key-b]\nflags:\n  - {key: flags/b.yaml}\n", map[string]string{fileB: flagFile(2)}),
		pass(setOne, setTwo),
	)

	status := cons.Status()
	assert.Equal(t, uint64(1), status.Generation, "the generation that served stays")
	assert.Equal(t, uint64(1), status.Failures)
	assert.NotEmpty(t, status.LastError)
	assert.Len(t, rec.all(), 1)
}

// passWithBootstrap ends a pass in which the flag set of the bootstrap file is present, with the files of the keys.
func passWithBootstrap(keys ...string) flagsource.Event {
	ev := pass(keys...)
	ev.Present = append(ev.Present, flagsource.BootstrapRef())

	return ev
}

func bootstrapSetOf(files map[string]string) flagsource.Event {
	ev := setEvent(setOne, "name: default\nflags:\n  - {connection: src, key: "+fileA+"}\n", files)
	ev.Set = flagsource.BootstrapRef()

	return ev
}

func bootstrapSet(keys string) flagsource.Event {
	body := "name: default\n" + keys + "flags:\n  - {connection: src, key: " + fileA + "}\n"
	ev := setEvent(setOne, body, map[string]string{fileA: flagFile(1)})
	ev.Set = flagsource.BootstrapRef()

	return ev
}

// The flag set of the bootstrap file is a flag set like the others, and a holder from the start: a flag set file that
// claims one of its API keys is the invalid one, and a flag set file may not take its name.
func TestConsumer_BootstrapFlagSet(t *testing.T) {
	t.Parallel()

	const (
		taking  = "name: other\napiKeys: [key-a]\nflags:\n  - {key: flags/b.yaml}\n"
		naming  = "name: default\napiKeys: [key-z]\nflags:\n  - {key: flags/b.yaml}\n"
		keyless = "name: keyless\npublic: true\nflags:\n  - {key: flags/b.yaml}\n"
	)

	filesB := map[string]string{fileB: flagFile(2)}

	tests := []struct {
		wantInvalid map[string]string
		name        string
		events      []flagsource.Event
		wantServed  int
	}{
		{
			name:       "alone: served like any flag set",
			events:     []flagsource.Event{bootstrapSet("apiKeys: [key-a]\n"), passWithBootstrap()},
			wantServed: 1,
		},
		{
			name: "a flag set file that claims its API key is invalid, at the start",
			events: []flagsource.Event{
				bootstrapSet("apiKeys: [key-a]\n"),
				setEvent(setTwo, taking, filesB),
				passWithBootstrap(setTwo),
			},
			wantServed:  1,
			wantInvalid: map[string]string{setTwo: "is claimed by the flags section of the bootstrap file"},
		},
		{
			name: "a flag set file named default is invalid",
			events: []flagsource.Event{
				bootstrapSet(""),
				setEvent(setTwo, naming, filesB),
				passWithBootstrap(setTwo),
			},
			wantServed:  1,
			wantInvalid: map[string]string{setTwo: "the flags section of the bootstrap file"},
		},
		{
			name: "other keys and other names live together",
			events: []flagsource.Event{
				bootstrapSet("apiKeys: [key-a]\n"),
				setEvent(setTwo, keyless, filesB),
				passWithBootstrap(setTwo),
			},
			wantServed: 2,
		},
		{
			name: "the flag set of the bootstrap file is public when it has no key, and a public flag key is its own",
			events: []flagsource.Event{
				bootstrapSet(
					"",
				),
				setEvent(
					setTwo,
					"name: other\npublic: true\nflags:\n  - {key: flags/a.yaml}\n",
					map[string]string{fileA: flagFile(1)},
				),
				passWithBootstrap(setTwo),
			},
			wantServed:  1,
			wantInvalid: map[string]string{setTwo: "public flag sets"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newRig(t)
			rig.feed(tt.events...)

			status := rig.cons.Status()
			assert.Equal(t, tt.wantServed, status.FlagSets)
			assert.Len(t, status.Invalid, len(tt.wantInvalid))

			for key, part := range tt.wantInvalid {
				assert.Contains(t, invalid(t, &status, key).Reason, part)
			}
		})
	}
}

func TestConsumer_Run_Twice(t *testing.T) {
	t.Parallel()

	rig := newRig(t)
	events := make(chan flagsource.Event)

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)

	go func() { done <- rig.cons.Run(ctx, events) }()

	// the first Run takes an event: it runs
	events <- passWithBootstrap()

	require.ErrorIs(t, rig.cons.Run(ctx, events), flagdata.ErrRunning)

	cancel()
	require.NoError(t, <-done)
}
