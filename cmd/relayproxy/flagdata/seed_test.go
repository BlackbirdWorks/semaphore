package flagdata_test

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagdata"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource"
)

// generationOf runs a consumer on the events and returns the last generation it offered to the cache directory.
func generationOf(t *testing.T, events ...flagsource.Event) *flagdata.Generation {
	t.Helper()

	var last *flagdata.Generation

	clk := newFakeClock()
	cons := flagdata.New(&flagdata.Config{
		Applier: &recorder{}, Now: clk.Now, ClaimGrace: grace,
		OnGeneration: func(gen *flagdata.Generation) { last = gen },
	})

	for i := range events {
		cons.Handle(context.Background(), &events[i])
	}

	require.NotNil(t, last)

	return last
}

func restoredOf(gen *flagdata.Generation) *flagdata.Restored {
	var objects [][]byte
	for _, obj := range gen.Objects {
		objects = append(objects, obj.Bytes)
	}

	return &flagdata.Restored{ETag: gen.ETag, Manifest: gen.Manifest, Objects: objects}
}

func TestConsumer_OnGeneration(t *testing.T) {
	t.Parallel()

	gen := generationOf(t,
		setEvent(setOne, setNoName, map[string]string{fileA: flagFile(1)}), pass(setOne),
	)

	assert.Equal(t, uint64(1), gen.Number)
	assert.Equal(t, uint64(1), gen.Revision)
	assert.NotEmpty(t, gen.ETag)
	assert.NotEmpty(t, gen.Manifest)
	assert.Len(t, gen.Objects, 2, "the flag file and the flag set document")

	kinds := []string{}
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
		assert.False(t, rig.cons.Status().Ready, "a restored state is not a pass: the relay is not ready on it")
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
		rig.feed(unreadable(setOne, "the store is refusing"), pass(setOne))

		status := rig.cons.Status()
		assert.Equal(t, 1, status.FlagSets)
		assert.True(t, invalid(t, &status, setOne).KeptPrevious)
	})

	t.Run("the restored state never decides a claim", func(t *testing.T) {
		t.Parallel()

		const rival = "apiKeys: [key-a]\nflags:\n  - {key: flags/b.yaml}\n"

		rig := newRig(t)
		rig.cons.Seed(restored)

		// both files name the flag set of the restored state and its key: as at a start without a cache, neither wins
		rig.feed(
			setEvent(setOne, setNoName, map[string]string{fileA: flagFile(1)}),
			setEvent(setTwo, rival, map[string]string{fileB: flagFile(2)}),
			pass(setOne, setTwo),
		)

		status := rig.cons.Status()
		assert.Len(t, status.Invalid, 2)
		assert.Equal(t, 0, status.FlagSets)
	})

	t.Run("a state that lacks an object is not served", func(t *testing.T) {
		t.Parallel()

		rig := newRig(t)
		rig.cons.Seed(&flagdata.Restored{ETag: restored.ETag, Manifest: restored.Manifest, Objects: restored.Objects[:1]})

		assert.Empty(t, rig.rec.all())
		assert.Equal(t, uint64(0), rig.cons.Status().Generation)
	})

	t.Run("a manifest that does not decode is not served", func(t *testing.T) {
		t.Parallel()

		rig := newRig(t)
		rig.cons.Seed(&flagdata.Restored{Manifest: []byte("not: [a manifest")})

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
	cons := flagdata.New(&flagdata.Config{Applier: rec, Now: clk.Now, ClaimGrace: grace, MaxObjects: 2})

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
