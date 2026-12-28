package relaycore_test

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/corehttp"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/polling"
	"github.com/blackbirdworks/semaphore/internal/relay/relaycore"
)

// jitterOff is the setting of `flagSets` that turns the jitter off.
const jitterOff = "  jitter: 0\n"

var errNoListing = errors.New("the listing is down")

// recordedWaits is a scheduler that hands every wait to the test, with the listings made before it, and ends it when
// the test has taken it.
type recordedWaits struct {
	waits chan recordedWait
	lists *atomic.Int32
}

type recordedWait struct {
	d     time.Duration
	lists int32
}

// countedLister counts the listings and fails every one after the first okLists.
type countedLister struct {
	objectstore.Lister

	lists   *atomic.Int32
	okLists int32
}

// span is the range a wait must be in; min and max are equal for a wait that is exact.
type span struct{ min, max time.Duration }

func (r recordedWaits) Wait(ctx context.Context, d time.Duration, _ <-chan struct{}) error {
	select {
	case r.waits <- recordedWait{d: d, lists: r.lists.Load()}:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("recorded waits: %w", context.Cause(ctx))
	}
}

func (c countedLister) List(ctx context.Context, req objectstore.ListRequest) (objectstore.ListPage, error) {
	if c.lists.Add(1) > c.okLists {
		return objectstore.ListPage{}, errNoListing
	}

	page, err := c.Lister.List(ctx, req)
	if err != nil {
		return page, fmt.Errorf("counted lister: %w", err)
	}

	return page, nil
}

// pollWaits starts a relay over one flag set file, polled every 10 s with a backoff capped at 20 s, whose listing
// works okLists times and fails from then on. It returns the relay and the next wait of its poll loop.
func pollWaits(
	t *testing.T, setting string, source func() float64, okLists int32,
) (*relaycore.Core, func() recordedWait) {
	t.Helper()

	dir := t.TempDir()
	require.NoError(t, os.Mkdir(filepath.Join(dir, "flagsets"), 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "flagsets", "a.yaml"), []byte(publicSetYAML), 0o600))

	opts := secretOptions(nil)
	doc := "version: 2\nconnections:\n  " + connName + ": {type: file, path: " + dir + "}\n" +
		"flagSets:\n  sources:\n    - {connection: " + connName + ", prefix: flagsets/}\n" +
		"  pollInterval: 10s\n" + setting

	lists := &atomic.Int32{}
	sched := recordedWaits{waits: make(chan recordedWait), lists: lists}
	core, err := relaycore.New(t.Context(), parse(t, doc, opts), &relaycore.Deps{
		Secrets: opts, Scheduler: sched, Jitter: source, NoConnectionChecks: true,
		TunePolling: func(cfg *polling.Config) {
			cfg.BackoffMax = 20 * time.Second

			backend := cfg.Backends[connName]
			backend.Lister = countedLister{Lister: backend.Lister, lists: lists, okLists: okLists}
			cfg.Backends[connName] = backend
		},
	})
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)

	go func() { done <- core.Run(ctx) }()

	t.Cleanup(func() {
		cancel()
		require.NoError(t, <-done)
		require.NoError(t, core.Shutdown(context.WithoutCancel(t.Context())))
	})

	return core, func() recordedWait {
		select {
		case d := <-sched.waits:
			return d
		case <-time.After(waitBound):
			require.FailNow(t, "the poll loop made no further wait")

			return recordedWait{}
		}
	}
}

// assertWithin asserts that a wait is in its span.
func assertWithin(t *testing.T, want span, got time.Duration) {
	t.Helper()

	assert.GreaterOrEqual(t, got, want.min-time.Millisecond)
	assert.LessOrEqual(t, got, want.max+time.Millisecond)
}

// A source that was never read waits the start schedule as the relay wires it (1 s, doubling, never above the backoff
// of 20 s), spread by the random source once.
func TestCore_PollStartRetry(t *testing.T) {
	t.Parallel()

	const sec = time.Second

	exact := func(waits ...time.Duration) []span {
		spans := make([]span, 0, len(waits))
		for _, d := range waits {
			spans = append(spans, span{min: d, max: d})
		}

		return spans
	}
	// half of the start wait up to all of it, then half of the backoff up to all of it
	random := []span{
		{min: sec / 2, max: sec}, {min: sec, max: 2 * sec}, {min: 2 * sec, max: 4 * sec},
		{min: 4 * sec, max: 8 * sec}, {min: 8 * sec, max: 16 * sec}, {min: 10 * sec, max: 20 * sec},
	}
	nominal := []time.Duration{sec, 2 * sec, 4 * sec, 8 * sec, 16 * sec, 20 * sec}

	tests := []struct {
		source     func() float64
		name       string
		setting    string
		want       []span
		wantSpread bool
	}{
		{name: "no source given: the relay draws at random", want: random, wantSpread: true},
		{
			name: "a given source spreads each wait once", source: func() float64 { return 0.75 }, wantSpread: true,
			want: exact(625*time.Millisecond, 1250*time.Millisecond, 2500*time.Millisecond, 5*sec, 10*sec,
				12500*time.Millisecond),
		},
		{name: "jitter zero is the exact start schedule", setting: jitterOff, want: exact(nominal...)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, next := pollWaits(t, tt.setting, tt.source, 0)

			got := make([]time.Duration, 0, len(tt.want))

			for i, want := range tt.want {
				wait := next()
				if i == 0 {
					assert.Positive(t, wait.lists, "the sources are read before the first wait")
				}

				assertWithin(t, want, wait.d)

				got = append(got, wait.d)
			}

			assert.Equal(t, tt.wantSpread, !assert.ObjectsAreEqual(nominal, got), "the waits: %v", got)
		})
	}
}

// The poll of the flag sources as the relay wires it: the first read at once, then the waits of the passes, of which
// the first one after a pass that worked is shortened by the start phase. The interval is 10 s, the backoff after a
// failed pass of a source that was read is capped at 20 s.
func TestCore_PollJitter(t *testing.T) {
	t.Parallel()

	const (
		waits  = 8
		always = math.MaxInt32
	)

	fixed := func() float64 { return 0.75 }
	highest := func() float64 { return 0.999999 }
	random := span{min: 9 * time.Second, max: 11 * time.Second}
	exact := func(d time.Duration) span { return span{min: d, max: d} }

	tests := []struct {
		source     func() float64
		name       string
		setting    string
		wantFirst  span
		wantWait   span
		okLists    int32 // the listings that work before every one fails
		wantVaried bool
	}{
		{
			name:      "no source given: the relay draws at random",
			wantFirst: span{min: 4 * time.Second, max: 11 * time.Second}, wantWait: random, wantVaried: true,
			okLists: always,
		},
		{
			name: "no source given: a failed pass after a read waits a random part of the backoff", okLists: 1,
			wantFirst: span{min: 4 * time.Second, max: 11 * time.Second},
			wantWait:  span{min: 10 * time.Second, max: 20 * time.Second}, wantVaried: true,
		},
		{
			name: "a given source sets the phase and the interval", source: fixed,
			wantFirst: exact(6750 * time.Millisecond), wantWait: exact(10500 * time.Millisecond),
			okLists: always,
		},
		{
			name: "a given source sets the backoff after a read", source: fixed, okLists: 1,
			wantFirst: exact(6750 * time.Millisecond), wantWait: exact(12500 * time.Millisecond),
		},
		{
			name:   "the highest draw and a start timeout below the phase span: the first read does not wait",
			source: highest, setting: "startTimeout: 4s\n", okLists: always,
			wantFirst: exact(6 * time.Second), wantWait: exact(11 * time.Second),
		},
		{
			name: "jitter zero is the exact interval and no phase", setting: jitterOff,
			wantFirst: exact(10 * time.Second), wantWait: exact(10 * time.Second), okLists: always,
		},
		{
			name: "jitter zero is the exact backoff after a read", setting: jitterOff, okLists: 1,
			wantFirst: exact(10 * time.Second), wantWait: exact(20 * time.Second),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			core, next := pollWaits(t, tt.setting, tt.source, tt.okLists)

			first := next()
			assert.Positive(t, first.lists, "the sources are read before the first wait")
			assertWithin(t, tt.wantFirst, first.d)

			if tt.okLists > 0 {
				probes := corehttp.NewReadiness(core)

				assert.Eventually(t, func() bool {
					code, _ := probes.Ready()

					return code == http.StatusOK
				}, waitBound, time.Millisecond, "the start succeeds")
			}

			seen := map[string]struct{}{}

			for range waits {
				got := next().d
				assertWithin(t, tt.wantWait, got)

				seen[got.String()] = struct{}{}
			}

			assert.Equal(t, tt.wantVaried, len(seen) > 1, "the waits differ: %v", seen)
		})
	}
}
