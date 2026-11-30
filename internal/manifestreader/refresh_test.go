package manifestreader_test

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/manifestreader"
)

// A refresh polls at once, with no tick of the scheduler: it reports the generation the reader holds, whether the
// round changed it, and the class of a failure.
func TestReader_Refresh(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		wantPoll       string
		publishGen     uint64
		wantGeneration uint64
		wantRevision   uint64
		wantChanged    bool
	}{
		{
			name:           "a new generation",
			publishGen:     2,
			wantPoll:       manifestreader.PollUpdated,
			wantGeneration: 2,
			wantRevision:   2,
			wantChanged:    true,
		},
		{name: "nothing new", wantPoll: manifestreader.PollNotModified, wantGeneration: 1, wantRevision: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := newFakeStore()
			publish(t, store, 1, threeObjects()...)

			rdr := startRig(t, store, &manifestreader.Config{})

			if tt.publishGen != 0 {
				publish(t, store, tt.publishGen, threeObjects()...)
			}

			result, err := rdr.reader.Refresh(t.Context())
			require.NoError(t, err)

			assert.Equal(t, tt.wantPoll, result.Poll.Result)
			assert.Equal(t, tt.wantGeneration, result.Generation)
			assert.Equal(t, tt.wantRevision, result.Revision, "the revision of the last snapshot")
			assert.Equal(t, tt.wantChanged, result.Changed)
		})
	}
}

// manualClock is a clock the test moves.
type manualClock struct {
	now atomic.Pointer[time.Time]
}

func (c *manualClock) Now() time.Time { return *c.now.Load() }

func (c *manualClock) advance(d time.Duration) {
	next := c.Now().Add(d)
	c.now.Store(&next)
}

// A refresh cuts the wait short, but the time that passed counts: however many refreshes interrupt the waits, the
// retry of a failed object runs once its instant came. The manifest answers 304 all along.
func TestReader_RefreshesDoNotPostponeARetry(t *testing.T) {
	t.Parallel()

	const backoffMax = 100 * time.Second

	start := time.Date(2026, time.November, 27, 12, 0, 0, 0, time.UTC)
	clk := &manualClock{}
	clk.now.Store(&start)

	store := newFakeStore()
	objs := threeObjects()
	publish(t, store, 1, objs...)
	store.failNext(keyOf(t, objs[0]), &manifestreader.FetchError{Err: errBoom, Reason: manifestreader.ReasonDenied})

	rdr := startRig(t, store, &manifestreader.Config{BackoffMax: backoffMax}, manifestreader.WithClock(clk.Now))
	store.takeCalls()

	tests := []struct {
		name          string
		advance       time.Duration
		wantObjectGet int
		wantRevision  uint64
	}{
		{name: "30s after the failure", advance: 30 * time.Second, wantRevision: 1},
		{name: "70s after it", advance: 40 * time.Second, wantRevision: 1},
		{name: "90s after it", advance: 20 * time.Second, wantRevision: 1},
		// the recovery of the object is a snapshot of its own, at the same generation
		{name: "101s after it: the retry is due", advance: 11 * time.Second, wantObjectGet: 1, wantRevision: 2},
	}

	for _, tt := range tests {
		clk.advance(tt.advance)

		result, err := rdr.reader.Refresh(t.Context())
		require.NoError(t, err, tt.name)
		assert.Equal(t, manifestreader.PollNotModified, result.Poll.Result, tt.name)
		assert.Equal(t, uint64(1), result.Generation, tt.name)
		assert.Equal(t, tt.wantRevision, result.Revision, "%s: the revision of the last snapshot", tt.name)

		// the reader entered its next wait, and took the time it started on: the clock moves only after that
		rdr.settle()

		manifestGets, objectGets := 0, 0

		for _, c := range store.takeCalls() {
			if c.Key == keyOf(t, objs[0]) {
				objectGets++
			} else if c.Key == manifestKey {
				manifestGets++
			}
		}

		assert.Equal(t, 1, manifestGets, "%s: one poll of the manifest", tt.name)
		assert.Equal(t, tt.wantObjectGet, objectGets, "%s: requests of the failed object", tt.name)
	}
}

// A refresh does not wait for the spread of the fetches: the delay that keeps replicas from fetching a new generation
// together is for the rounds of the schedule, and whoever asks for a refresh waits for its result.
func TestReader_RefreshSkipsTheFetchSpread(t *testing.T) {
	t.Parallel()

	store := newFakeStore()
	publish(t, store, 1, threeObjects()...)

	rdr := startRig(t, store, &manifestreader.Config{PollInterval: time.Hour, FetchSpread: time.Hour}, fixedJitter(0.9))
	publish(t, store, 2, threeObjects()...)

	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()

	result, err := rdr.reader.Refresh(ctx)
	require.NoError(t, err)

	assert.Equal(t, uint64(2), result.Generation)
	assert.True(t, result.Changed)
	// the spread delay would be the jitter (0.9) of the window (an hour)
	for _, wait := range rdr.sched.waited() {
		assert.Equal(t, time.Hour, wait, "the scheduler was asked for the wait between the rounds only")
	}
}

// A refresh requested while a round runs is served by a round that starts after the request: the round that runs read
// the manifest before, so the content published after that read is seen by the request, never the older one.
func TestReader_RefreshDuringARoundSeesWhatWasPublishedAfterItsRead(t *testing.T) {
	t.Parallel()

	store := newFakeStore()
	publish(t, store, 1, threeObjects()...)

	rdr := startRig(t, store, &manifestreader.Config{})

	changed := func(gen int) []obj {
		objs := threeObjects()
		objs[0].content = fmt.Sprintf(`{"alpha":%d}`, gen)

		return objs
	}

	entered := make(chan string, 8)
	release := make(chan struct{})
	store.gate = func(ctx context.Context, key string) {
		entered <- key

		select {
		case <-release:
		case <-ctx.Done():
		}
	}

	publish(t, store, 2, changed(2)...)

	type outcome struct {
		err    error
		result manifestreader.RefreshResult
	}

	first := make(chan outcome, 1)

	go func() {
		result, err := rdr.reader.Refresh(t.Context())
		first <- outcome{result: result, err: err}
	}()

	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		require.FailNow(t, "the round did not reach its download")
	}

	// the round read the manifest of generation 2; generation 3 is published after that read
	publish(t, store, 3, changed(3)...)

	second := make(chan outcome, 1)

	go func() {
		result, err := rdr.reader.Refresh(t.Context())
		second <- outcome{result: result, err: err}
	}()

	close(release)

	select {
	case got := <-second:
		require.NoError(t, got.err)
		assert.Equal(t, uint64(3), got.result.Generation, "the request sees the generation published after the read")
	case <-time.After(5 * time.Second):
		require.FailNow(t, "the second refresh did not return")
	}

	got := <-first
	require.NoError(t, got.err)
	assert.Equal(t, uint64(2), got.result.Generation, "the first request was served by the round that was running")
}

// A refresh that arrives during the fetch spread delay of a scheduled round cuts the delay short and is served by the
// round that starts at once after it: it is not left waiting for a full poll interval.
//
// It proves: the refresh returns without a tick of the scheduler once the delay ended, and its result holds the
// generation. It cannot prove that the refresh was served by a round that started after it arrived (the content does
// not change in between); the deterministic row for that is TestRefreshCallsDuringARoundShareTheNextRound, and the
// one above it for the content published after the manifest read.
func TestReader_RefreshDuringTheSpreadDelayIsServedByTheNextRound(t *testing.T) {
	t.Parallel()

	store := newFakeStore()
	publish(t, store, 1, threeObjects()...)

	rdr := startRig(t, store, &manifestreader.Config{PollInterval: time.Hour, FetchSpread: time.Hour}, fixedJitter(0.9))
	changed := threeObjects()
	changed[0].content = `{"alpha":2}`
	publish(t, store, 2, changed...)

	// the tick of the scheduler starts a scheduled round: it reads generation 2 and waits out the spread delay
	rdr.sched.release <- struct{}{}

	select {
	case <-rdr.sched.entered:
	case <-time.After(5 * time.Second):
		require.FailNow(t, "the round did not reach the spread delay")
	}

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	result, err := rdr.reader.Refresh(ctx)
	require.NoError(t, err, "the refresh is served without waiting for a poll interval")
	assert.Equal(t, uint64(2), result.Generation)
}

// A nudge polls at once with no tick of the scheduler, through the loop that polls on schedule: one conditional GET of
// the manifest, and the fetches of a new generation wait their spreading delay (a refresh does not wait). It does
// nothing when the reader has read that ETag already, and when the reader is not polling.
// heldPlain makes a row of TestReader_Nudge name the ETag the reader holds, as the store gave it.
const heldPlain = "plain"

func TestReader_Nudge(t *testing.T) {
	t.Parallel()

	tests := []struct {
		failWith       error
		name           string
		etag           string
		useHeldETag    string
		publishGen     uint64
		wantGeneration uint64
		wantDropped    uint64
		wantSpread     time.Duration
		wantWait       time.Duration
		wantCalls      int
		nudges         int
		notStarted     bool
		stopped        bool
		changeObject   bool
		wantNudged     bool
		// refreshInSpread nudges twice and then refreshes while the fetches of a new generation wait, and fails the
		// poll of the round after.
		refreshInSpread bool
	}{
		{
			name: "a new generation is polled at once: one conditional GET of the manifest", publishGen: 2,
			wantNudged: true, wantGeneration: 2, wantCalls: 1,
		},
		{
			name: "a nudge that names the new ETag polls", publishGen: 2, etag: "not-the-held-one", wantNudged: true,
			wantGeneration: 2, wantCalls: 1,
		},
		{
			name: "a nudge that names the ETag the reader read is turned down", useHeldETag: heldPlain,
			wantNudged: false, wantGeneration: 1, wantCalls: 0,
		},
		{
			name: "quotes and a weak prefix are not part of the tag", useHeldETag: "weak", wantNudged: false,
			wantGeneration: 1, wantCalls: 0,
		},
		{
			name: "the fetches of the new generation wait the spreading delay of a scheduled poll", publishGen: 2,
			changeObject: true, wantNudged: true, wantGeneration: 2, wantCalls: 2, wantSpread: 2500 * time.Millisecond,
		},
		{
			name:     "a nudge during the backoff after a failed poll does not poll: the backoff runs to its deadline",
			failWith: asked(0), wantWait: sec(60), wantNudged: false, wantDropped: 1, wantGeneration: 1, wantCalls: 1,
		},
		{
			name: "a nudge during a Retry-After wait does not poll", failWith: asked(sec(120)), wantWait: sec(120),
			wantNudged: false, wantDropped: 1, wantGeneration: 1, wantCalls: 1,
		},
		{
			name: "a burst of nudges is one poll", nudges: 3, wantNudged: true, wantGeneration: 1, wantCalls: 5,
		},
		{
			name:     "a refresh that takes over from a nudge round: a failed poll after it backs off",
			failWith: asked(0), publishGen: 2, changeObject: true, refreshInSpread: true, wantWait: sec(60),
			wantDropped: 1, wantSpread: 2500 * time.Millisecond, wantNudged: true, wantGeneration: 2,
		},
		{name: "a reader that does not run is not nudged", notStarted: true, wantNudged: false},
		{name: "a reader that stopped is not nudged", stopped: true, wantNudged: false, wantGeneration: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := newFakeStore()
			publish(t, store, 1, threeObjects()...)

			if tt.notStarted {
				idle, err := manifestreader.New(store, &manifestreader.Config{
					ManifestKey: manifestKey, Connection: connControl, Channel: testChannel,
				})
				require.NoError(t, err)
				assert.Equal(t, tt.wantNudged, idle.Nudge(""))

				return
			}

			if tt.nudges > 0 {
				burstOfNudges(t, store, tt.nudges, tt.wantCalls)

				return
			}

			opts := []manifestreader.Option{}
			if tt.wantSpread > 0 {
				opts = append(opts, manifestreader.WithJitter(func() float64 { return 0.5 }))
			}

			rdr := startRig(t, store, &manifestreader.Config{FetchSpread: 5 * time.Second}, opts...)
			held := etagAt(store, manifestKey)
			store.takeCalls()

			if tt.refreshInSpread {
				objs := threeObjects()
				objs[0].content = `{"alpha":99}`

				publish(t, store, tt.publishGen, objs...)

				// the first nudge starts the round, the second one comes while its fetches wait: a stray nudge
				require.Equal(t, tt.wantNudged, rdr.reader.Nudge(""))
				rdr.settle()
				require.Equal(t, tt.wantNudged, rdr.reader.Nudge(""))
				rdr.settle()

				store.failNext(manifestKey, tt.failWith)

				refreshed := make(chan error, 1)

				go func() {
					_, err := rdr.reader.Refresh(t.Context())
					refreshed <- err
				}()

				// the refresh ends the wait and takes the round; the next poll fails, and its wait is the backoff
				require.NoError(t, <-refreshed)
				rdr.settle()

				waits := rdr.sched.waited()
				assert.Equal(t, tt.wantWait, waits[len(waits)-1], "the wait after the failed poll")
				assert.Equal(t, tt.wantGeneration, rdr.reader.Status().Manifest.Generation)

				// the reader is in its backoff: a stray nudge did not start another poll, and a new one is dropped
				assert.False(t, rdr.reader.Nudge(""))
				assert.Equal(t, tt.wantDropped, rdr.reader.NudgesDropped())

				return
			}

			if tt.failWith != nil {
				// the next poll fails: the reader waits after it, and a nudge in that wait is dropped
				store.failNext(manifestKey, tt.failWith)
				rdr.round()

				waits := rdr.sched.waited()
				assert.Equal(t, tt.wantWait, waits[len(waits)-1], "the wait after the failed poll")

				require.Equal(t, tt.wantNudged, rdr.reader.Nudge(""))
				assert.Equal(t, tt.wantDropped, rdr.reader.NudgesDropped())

				// the backoff ends at its own deadline: one poll, then the regular wait
				calls := rdr.round()
				assert.Len(t, calls, tt.wantCalls)
				assert.Len(t, rdr.sched.waited(), len(waits)+1, "no wait was cut short")
				assert.Equal(t, tt.wantGeneration, rdr.reader.Status().Manifest.Generation)

				return
			}

			etag := nudgeETag(tt.etag, tt.useHeldETag, held)

			if tt.stopped {
				rdr.stop()
			}

			if tt.publishGen != 0 {
				objs := threeObjects()
				if tt.changeObject {
					objs[0].content = `{"alpha":99}`
				}

				publish(t, store, tt.publishGen, objs...)
			}

			require.Equal(t, tt.wantNudged, rdr.reader.Nudge(etag))

			if tt.wantNudged {
				if tt.wantSpread > 0 {
					rdr.settle()
					assert.Equal(t, tt.wantSpread, rdr.sched.waited()[len(rdr.sched.waited())-1], "the spreading delay")

					rdr.sched.release <- struct{}{}
				}

				rdr.settle()
			}

			assert.Len(t, store.takeCalls(), tt.wantCalls)

			if !tt.stopped {
				assert.Equal(t, tt.wantGeneration, rdr.reader.Status().Manifest.Generation)
			}
		})
	}
}

// gatedStore holds the first Get of the manifest until the test lets it go.
type gatedStore struct {
	*fakeStore

	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (g *gatedStore) Get(ctx context.Context, req manifestreader.GetRequest) (manifestreader.Object, error) {
	if req.Key == manifestKey {
		g.once.Do(func() {
			g.entered <- struct{}{}

			<-g.release
		})
	}

	return g.fakeStore.Get(ctx, req)
}

// burstOfNudges nudges a reader whose round is running: the nudges are one request, so the reader polls once more.
func burstOfNudges(t *testing.T, store *fakeStore, nudges, wantCalls int) {
	t.Helper()

	gated := &gatedStore{fakeStore: store, entered: make(chan struct{}), release: make(chan struct{})}
	rdr := launchRig(t, gated, &manifestreader.Config{FetchSpread: 5 * time.Second, DisableJitter: true})

	select {
	case <-gated.entered:
	case <-t.Context().Done():
		require.FailNow(t, "the first round did not start")
	}

	for range nudges {
		require.True(t, rdr.reader.Nudge(""), "the reader is polling")
	}

	close(gated.release)

	// the wait after the first round is cut by the request that the nudges made, and the second round waits again
	rdr.settle()
	rdr.settle()

	assert.Len(t, store.takeCalls(), wantCalls)
	assert.Equal(t, uint64(1), rdr.reader.Status().Manifest.Generation)
}

// nudgeETag is the ETag a row of TestReader_Nudge names: its own, or the one the reader holds (plain or weak).
func nudgeETag(own, useHeld, held string) string {
	switch useHeld {
	case heldPlain:
		return held
	case "weak":
		return `W/"` + strings.Trim(held, `"`) + `"`
	}

	return own
}
