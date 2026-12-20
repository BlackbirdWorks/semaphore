package polling_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/ratelimit"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/polling"
)

// A connection whose limit is lower than the requests of one full pass, but not lower than the requests of one flag set
// file (the listing, the file and its flag file), starves no file: what a pass read stays read, so each pass moves on
// and every flag set file is served after some passes. A change to the last flag file in the order of the pass is
// picked up within a bounded number of passes.
func TestSource_Poll_RateLimitLowerThanAPassServesEveryFile(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		sets      int
		perSecond int
		// wantServedWithin and wantChangeWithin bound the number of passes, one second apart.
		wantServedWithin int
		wantChangeWithin int
	}{
		{name: "the minimum: a listing, a set file and its flag file", sets: 8, perSecond: 3,
			wantServedWithin: 20, wantChangeWithin: 20},
		{name: "one more than the minimum", sets: 8, perSecond: 4, wantServedWithin: 20, wantChangeWithin: 20},
		{name: "many sets, the minimum", sets: 24, perSecond: 3, wantServedWithin: 60, wantChangeWithin: 60},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := newMemStore(nil)
			last := fillSets(store, tt.sets)

			now := time.Date(2025, 6, 15, 12, 0, 0, 0, time.UTC)
			limited, lister := ratelimit.Wrap(connSrc, tt.perSecond, store, store, func() time.Time { return now })

			src, err := polling.New(&polling.Config{
				Backends:    map[string]polling.Backend{connSrc: {Store: limited, Lister: lister}},
				Sources:     []polling.SourceSpec{sourceSpec()},
				Concurrency: 1,
			})
			require.NoError(t, err)

			served := map[string]int{}
			run := func() {
				now = servePass(t, src, served, now)
			}

			for range tt.wantServedWithin {
				if len(served) == tt.sets {
					break
				}

				run()
			}

			assert.Len(t, served, tt.sets, "every flag set file is served within %d passes", tt.wantServedWithin)

			before := served[last.set]

			store.put(last.flag, flagFile(2))

			for range tt.wantChangeWithin {
				if served[last.set] > before {
					break
				}

				run()
			}

			assert.Greater(t, served[last.set], before, "a change to the last flag file is served within %d passes",
				tt.wantChangeWithin)
			assert.Positive(t, limited.Refused())
		})
	}
}

// lastSet is the keys of the flag set file that comes last in the order of a pass, and of its flag file.
type lastSet struct{ set, flag string }

// fillSets puts count flag set files in the store, each naming a flag file of its own, and returns the last one.
func fillSets(store *memStore, count int) lastSet {
	var last lastSet

	for i := range count {
		last = lastSet{
			set:  fmt.Sprintf("%ss-%03d.yaml", setsPrefix, i),
			flag: fmt.Sprintf("flags/f-%03d.yaml", i),
		}

		store.put(last.flag, flagFile(1))
		store.put(last.set, setNaming(fmt.Sprintf("key-%03d", i), last.flag))
	}

	return last
}

// servePass runs one pass, counts the flag set files it served by key, and returns the clock one second later.
func servePass(t *testing.T, src *polling.Source, served map[string]int, now time.Time) time.Time {
	t.Helper()

	events, err := pass(t, src)
	require.NoError(t, err)

	for i := range events {
		if events[i].Kind == flagsource.KindSet {
			served[events[i].Set.Key]++
		}
	}

	return now.Add(time.Second)
}
