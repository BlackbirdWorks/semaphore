package polling_test

import (
	"context"
	"fmt"
	"strconv"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/polling"
)

const (
	refreshInterval = time.Second
	callerStagger   = 20 * time.Millisecond
)

// intervalCall is one caller of RefreshFiles: it names the files of its flag set.
type intervalCall struct {
	files []flagsource.Ref
}

// setRef is the flag set file n of the connection under the sets prefix.
func setRef(connection string, n int) flagsource.Ref {
	return flagsource.Ref{Connection: connection, Key: setsPrefix + "s" + strconv.Itoa(n) + ".yaml"}
}

// RefreshFiles asks a place for a pass at most once per RefreshInterval, however many flag sets and callers share it:
// the callers that arrive inside the interval of a place share the one pass that starts when the interval ends.
func TestSource_RefreshFiles_Interval(t *testing.T) {
	t.Parallel()

	tenInOne := make([]intervalCall, 10)
	for i := range tenInOne {
		tenInOne[i] = intervalCall{files: []flagsource.Ref{setRef("a", i)}}
	}

	tenInTen := make([]intervalCall, 10)
	for i := range tenInTen {
		tenInTen[i] = intervalCall{files: []flagsource.Ref{setRef("p"+strconv.Itoa(i), 0)}}
	}

	shared := []intervalCall{
		{files: []flagsource.Ref{setRef("shared", 1), setRef("private1", 1)}},
		{files: []flagsource.Ref{setRef("shared", 2), setRef("private2", 2)}},
	}

	tests := []struct {
		// wantFirst are the passes that each place has at the end of the first interval, wantAll after every caller
		// was answered; both are passes added to what the places did when the callers started.
		wantFirst map[string]uint64
		wantAll   map[string]uint64
		name      string
		calls     []intervalCall
		interval  time.Duration
	}{
		{
			name: "ten flag sets in one place", interval: refreshInterval, calls: tenInOne,
			wantFirst: map[string]uint64{"a": 1}, wantAll: map[string]uint64{"a": 2},
		},
		{
			name: "ten flag sets in ten places", interval: refreshInterval, calls: tenInTen,
			wantFirst: placesWith(10, 1), wantAll: placesWith(10, 1),
		},
		{
			name: "a shared place and a private place for each flag set", interval: refreshInterval, calls: shared,
			wantFirst: map[string]uint64{"shared": 1, "private1": 1, "private2": 1},
			wantAll:   map[string]uint64{"shared": 2, "private1": 1, "private2": 1},
		},
		{
			name: "no interval gives each caller its own pass", interval: 0, calls: tenInOne,
			wantFirst: map[string]uint64{"a": 10}, wantAll: map[string]uint64{"a": 10},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				src, places := intervalSource(t, tt.interval, tt.calls)

				before := attemptsOf(src)

				var wg sync.WaitGroup

				for _, call := range tt.calls {
					wg.Go(func() { assert.NoError(t, src.RefreshFiles(t.Context(), call.files)) })

					time.Sleep(callerStagger) // arrival times only; the fake clock orders them
				}

				// the end of the first interval, every caller has arrived
				time.Sleep(refreshInterval/2 - time.Duration(len(tt.calls))*callerStagger/2)
				synctest.Wait()

				assert.Equal(t, tt.wantFirst, since(attemptsOf(src), before, places), "first interval")

				wg.Wait()

				assert.Equal(t, tt.wantAll, since(attemptsOf(src), before, places), "all callers answered")
			})
		})
	}
}

func placesWith(n int, passes uint64) map[string]uint64 {
	out := map[string]uint64{}
	for i := range n {
		out["p"+strconv.Itoa(i)] = passes
	}

	return out
}

// intervalSource starts a source with a place for every connection the calls name (one prefix each) and waits for the
// first pass of every place.
func intervalSource(t *testing.T, interval time.Duration, calls []intervalCall) (*polling.Source, []string) {
	t.Helper()

	stores := map[string]*gatedStore{}

	var names []string

	for _, call := range calls {
		for _, ref := range call.files {
			if _, ok := stores[ref.Connection]; ok {
				continue
			}

			names = append(names, ref.Connection)
			stores[ref.Connection] = newGatedStore(nil)
		}
	}

	backends := map[string]polling.Backend{}

	specs := make([]polling.SourceSpec, 0, len(names))

	for _, name := range names {
		backends[name] = polling.Backend{Store: stores[name], Lister: stores[name]}
		specs = append(specs, polling.SourceSpec{Connection: name, Prefix: setsPrefix})
	}

	for _, call := range calls {
		for i, ref := range call.files {
			flagKey := fmt.Sprintf("flags/%s-%s.yaml", ref.Connection, ref.Key[len(setsPrefix):])
			stores[ref.Connection].put(flagKey, flagFile(i+1))
			stores[ref.Connection].put(ref.Key, "apiKeys: [key-"+ref.Connection+"]\nflags:\n  - {key: "+flagKey+"}\n")
		}
	}

	src, err := polling.New(&polling.Config{
		Backends: backends, Sources: specs, Concurrency: 2, DisableJitter: true,
		PassTimeout: 24 * 365 * time.Hour, RefreshInterval: interval, Now: time.Now,
	})
	require.NoError(t, err)

	out := make(chan flagsource.Event, 4096)
	done := make(chan error, 1)

	ctx, cancel := context.WithCancel(t.Context())

	go func() { done <- src.Run(ctx, out) }()

	go func() {
		for {
			select {
			case <-out:
			case <-ctx.Done():
				return
			}
		}
	}()

	t.Cleanup(func() {
		cancel()
		assert.NoError(t, <-done)
	})

	synctest.Wait()

	// the interval of the first pass of a place is over, as for a relay that has run for a while
	time.Sleep(2 * refreshInterval)
	synctest.Wait()

	return src, names
}

func attemptsOf(src *polling.Source) map[string]uint64 {
	snapshot := src.Stats()
	out := map[string]uint64{}

	for _, one := range snapshot.Sources {
		out[one.Source] = one.Attempts
	}

	return out
}

// since is the passes each named place made after the before snapshot.
func since(after, before map[string]uint64, places []string) map[string]uint64 {
	out := map[string]uint64{}

	for _, name := range places {
		key := flagsource.Scope{Connection: name, Prefix: setsPrefix}.String()
		out[name] = after[key] - before[key]
	}

	return out
}
