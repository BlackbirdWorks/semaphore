package polling_test

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/polling"
)

// A nudge of one connection wakes the places that read from it and no other: the other place makes no request.
func TestSource_NudgeConnection_WakesOnlyThePlacesOfTheConnection(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		stores := map[string]*memStore{
			"a": newMemStore(map[string]string{setsPrefix + "a.yaml": setA, fileA: flagFile(1)}),
			"b": newMemStore(map[string]string{setsPrefix + "b.yaml": setB, fileB: flagFile(2)}),
		}

		src, err := polling.New(&polling.Config{
			Backends: map[string]polling.Backend{
				"a": {Store: stores["a"], Lister: stores["a"]}, "b": {Store: stores["b"], Lister: stores["b"]},
			},
			Sources: []polling.SourceSpec{
				{Connection: "a", Prefix: setsPrefix}, {Connection: "b", Prefix: setsPrefix},
			},
			Concurrency: 2, DisableJitter: true, PollInterval: time.Hour,
		})
		require.NoError(t, err)

		ctx, cancel := context.WithCancel(context.Background())
		out := make(chan flagsource.Event, 4096)
		done := make(chan error, 1)

		go func() { done <- src.Run(ctx, out) }()

		synctest.Wait()

		listsA, listsB := stores["a"].listsOf(setsPrefix), stores["b"].listsOf(setsPrefix)
		require.Positive(t, listsA)
		require.Positive(t, listsB)

		assert.False(t, src.NudgeConnection("elsewhere"), "no place reads from a connection nobody names")
		synctest.Wait()

		assert.True(t, src.NudgeConnection("a"))
		synctest.Wait()

		assert.Greater(t, stores["a"].listsOf(setsPrefix), listsA, "the place of the connection made its pass")
		assert.Equal(t, listsB, stores["b"].listsOf(setsPrefix), "the other place made no request")

		assert.True(t, src.Nudge())
		synctest.Wait()
		assert.Greater(t, stores["b"].listsOf(setsPrefix), listsB, "a nudge of every place still reaches both")

		cancel()
		synctest.Wait()
		require.NoError(t, <-done)
	})
}

// A flag file that was missing is not asked for again for a few passes; a nudge of its connection makes the pass that
// follows read it at once, and without a nudge the back-off goes on.
func TestSource_NudgeConnection_ARecreatedFileIsReadAtOnce(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wake func(src *polling.Source)
		name string
		// wantRead tells whether the pass that the wake-up makes reads the file.
		wantRead bool
	}{
		{
			name:     "a nudge of its connection",
			wake:     func(src *polling.Source) { src.NudgeConnection(connSrc) },
			wantRead: true,
		},
		{name: "a nudge of every place", wake: func(src *polling.Source) { src.Nudge() }, wantRead: true},
		{name: "no signal: the back-off goes on", wake: func(*polling.Source) {}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				store := newMemStore(map[string]string{setsPrefix + "a.yaml": setA})
				src := newSource(
					t,
					store,
					func(c *polling.Config) { c.PollInterval = time.Minute; c.DisableJitter = true },
				)

				ctx, cancel := context.WithCancel(context.Background())
				out := make(chan flagsource.Event, 4096)
				done := make(chan error, 1)

				go func() { done <- src.Run(ctx, out) }()

				synctest.Wait()

				// the file is missing for several passes: the asks for it become rarer
				for range 4 {
					time.Sleep(time.Minute)
					synctest.Wait()
				}

				before := store.getsOf(fileA) + store.headsOf(fileA)
				require.Positive(t, before)

				store.put(fileA, flagFile(7))
				tt.wake(src)
				synctest.Wait()

				// the next pass is a minute away: only a wake-up can make the file be read now
				served := servedFile(out)

				assert.Equal(t, tt.wantRead, served)

				time.Sleep(time.Minute)
				synctest.Wait()

				served = served || servedFile(out)

				assert.Equal(t, tt.wantRead, served, "by the next pass of the schedule")

				cancel()
				synctest.Wait()
				require.NoError(t, <-done)
			})
		})
	}
}

// servedFile drains the events and tells whether one of them is a flag set with its file.
func servedFile(out chan flagsource.Event) bool {
	served := false

	for len(out) > 0 {
		event := <-out
		if event.Kind == flagsource.KindSet && len(event.Files) == 1 {
			served = true
		}
	}

	return served
}
