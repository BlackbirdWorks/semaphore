package relaycore_test

import (
	"context"
	"errors"
	"fmt"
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

type brokenLister struct{ objectstore.Lister }

type countedLister struct {
	objectstore.Lister

	lists *atomic.Int32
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

func (brokenLister) List(context.Context, objectstore.ListRequest) (objectstore.ListPage, error) {
	return objectstore.ListPage{}, errNoListing
}

func (c countedLister) List(ctx context.Context, req objectstore.ListRequest) (objectstore.ListPage, error) {
	c.lists.Add(1)

	page, err := c.Lister.List(ctx, req)
	if err != nil {
		return page, fmt.Errorf("counted lister: %w", err)
	}

	return page, nil
}

// The poll of the flag sources as the relay wires it: the first read at once, then the waits of the passes, of which
// the first one after a pass that worked is shortened by the start phase. The interval is 10 s, the backoff after a
// failed pass is capped at 20 s.
func TestCore_PollJitter(t *testing.T) {
	t.Parallel()

	const (
		waits     = 8
		tolerance = time.Millisecond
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
		failing    bool
		wantVaried bool
	}{
		{
			name:      "no source given: the relay draws at random",
			wantFirst: span{min: 4 * time.Second, max: 11 * time.Second}, wantWait: random, wantVaried: true,
		},
		{
			name: "no source given: a failed pass waits a random part of the backoff", failing: true,
			wantFirst: span{min: 10 * time.Second, max: 20 * time.Second},
			wantWait:  span{min: 10 * time.Second, max: 20 * time.Second}, wantVaried: true,
		},
		{
			name: "a given source sets the phase and the interval", source: fixed,
			wantFirst: exact(6750 * time.Millisecond), wantWait: exact(10500 * time.Millisecond),
		},
		{
			name: "a given source sets the backoff", source: fixed, failing: true,
			wantFirst: exact(12500 * time.Millisecond), wantWait: exact(12500 * time.Millisecond),
		},
		{
			name:   "the highest draw and a start timeout below the phase span: the first read does not wait",
			source: highest, setting: "startTimeout: 4s\n",
			wantFirst: exact(6 * time.Second), wantWait: exact(11 * time.Second),
		},
		{
			name: "jitter zero is the exact interval and no phase", setting: "  jitter: 0\n",
			wantFirst: exact(10 * time.Second), wantWait: exact(10 * time.Second),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			dir := t.TempDir()
			require.NoError(t, os.Mkdir(filepath.Join(dir, "flagsets"), 0o750))
			require.NoError(t, os.WriteFile(filepath.Join(dir, "flagsets", "a.yaml"), []byte(publicSetYAML), 0o600))

			opts := secretOptions(nil)
			doc := "version: 2\nconnections:\n  " + connName + ": {type: file, path: " + dir + "}\n" +
				"flagSets:\n  sources:\n    - {connection: " + connName + ", prefix: flagsets/}\n" +
				"  pollInterval: 10s\n" + tt.setting

			lists := &atomic.Int32{}
			sched := recordedWaits{waits: make(chan recordedWait), lists: lists}
			core, err := relaycore.New(t.Context(), parse(t, doc, opts), &relaycore.Deps{
				Secrets: opts, Scheduler: sched, Jitter: tt.source, NoConnectionChecks: true,
				TunePolling: func(cfg *polling.Config) {
					cfg.BackoffMax = 20 * time.Second

					backend := cfg.Backends[connName]
					if tt.failing {
						backend.Lister = brokenLister{Lister: backend.Lister}
					}

					backend.Lister = countedLister{Lister: backend.Lister, lists: lists}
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

			next := func() recordedWait {
				select {
				case d := <-sched.waits:
					return d
				case <-time.After(waitBound):
					require.FailNow(t, "the poll loop made no further wait")

					return recordedWait{}
				}
			}

			within := func(want span, got time.Duration) {
				assert.GreaterOrEqual(t, got, want.min-tolerance)
				assert.LessOrEqual(t, got, want.max+tolerance)
			}

			first := next()
			assert.Positive(t, first.lists, "the sources are read before the first wait")
			within(tt.wantFirst, first.d)

			if !tt.failing {
				probes := corehttp.NewReadiness(core)

				assert.Eventually(t, func() bool {
					code, _ := probes.Ready()

					return code == http.StatusOK
				}, waitBound, time.Millisecond, "the start succeeds")
			}

			seen := map[string]struct{}{}

			for range waits {
				got := next().d
				within(tt.wantWait, got)

				seen[got.String()] = struct{}{}
			}

			assert.Equal(t, tt.wantVaried, len(seen) > 1, "the waits differ: %v", seen)
		})
	}
}
