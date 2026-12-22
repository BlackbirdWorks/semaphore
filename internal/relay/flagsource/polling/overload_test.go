package polling_test

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/polling"
)

const flagsDir = "flags/"

// delayStore is a store whose every read of the keys under slowPrefix takes delay and ignores the cancellation, and
// answers with what the store held when the read began.
type delayStore struct {
	*memStore

	slowPrefix string
	delay      time.Duration
}

// overloadRun is a source on a delayStore whose objects all change together, and the record of when each change
// reached the events.
type overloadRun struct {
	*hangRun

	store *delayStore
	begin time.Time
	// changed are the instants of the versions, version 1 first; served is the newest version of each object seen in
	// the events; worst the longest change-to-serve of each object.
	changed []time.Time
	served  []int
	worst   []time.Duration
}

func (d *delayStore) Get(ctx context.Context, req objectstore.GetRequest) (objectstore.Object, error) {
	obj, err := d.memStore.Get(ctx, req)

	if strings.HasPrefix(req.Key, d.slowPrefix) {
		//idioms:allow nosleep: fake store delay runs inside synctest bubbles
		time.Sleep(d.delay)
	}

	return obj, err
}

// startOverload runs the source on the store with the poll interval of 10 s and the given number of reader slots.
func startOverload(
	t *testing.T, store *delayStore, readers, objects int, deadline time.Time,
) *overloadRun {
	t.Helper()

	src, err := polling.New(&polling.Config{
		Backends:      map[string]polling.Backend{connSrc: {Store: store, Lister: store}},
		Sources:       []polling.SourceSpec{sourceSpec()},
		Concurrency:   readers,
		DisableJitter: true,
		PollInterval:  fastPoll,
		StartDeadline: deadline,
		Logger:        slog.New(slog.DiscardHandler),
	})
	require.NoError(t, err)

	begin := time.Now()

	return &overloadRun{
		hangRun: newRun(src), store: store, begin: begin, changed: []time.Time{begin},
		served: make([]int, objects), worst: make([]time.Duration, objects),
	}
}

// step lets one second pass and, when the next change is due, makes it: put is called with the new version.
func (o *overloadRun) step(first, period time.Duration, put func(version int)) {
	time.Sleep(time.Second)
	synctest.Wait()

	if time.Since(o.begin) >= first+time.Duration(len(o.changed)-1)*period {
		o.changed = append(o.changed, time.Now())
		put(len(o.changed))
	}
}

// seen records that object i is served at version now.
func (o *overloadRun) seen(i, version int) {
	for ; o.served[i] < version; o.served[i]++ {
		if o.served[i] > 0 {
			o.worst[i] = max(o.worst[i], time.Since(o.changed[o.served[i]]))
		}
	}
}

// finish stops the run and lets the reads that still sleep end.
func (o *overloadRun) finish(t *testing.T) {
	t.Helper()

	o.stop(t)
	time.Sleep(o.store.delay)
	synctest.Wait()
}

// flagFilesStore is a store with a flag set file x that names count flag files f00, f01, ...; reads of the flag files
// take delay.
func flagFilesStore(count int, delay time.Duration) (*delayStore, []string) {
	names := make([]string, 0, count)
	bodies := map[string]string{}

	for i := range count {
		name := fmt.Sprintf("f%02d", i)
		names = append(names, name)
		bodies[flagsDir+name+".yaml"] = flagFile(1)
	}

	bodies[setsPrefix+"x.yaml"] = setOfFiles("key-x", names...)

	return &delayStore{memStore: newMemStore(bodies), slowPrefix: flagsDir, delay: delay}, names
}

// runOverload runs forty flag files that all change every period, read by eight readers whose every read takes 25 s,
// for an hour of fake time. It reports the longest change-to-serve of each file in listing order, the changes not
// served at the end and the age of the oldest.
func runOverload(t *testing.T, period time.Duration) ([]time.Duration, int, time.Duration) {
	t.Helper()

	store, names := flagFilesStore(40, 25*time.Second)
	run := startOverload(t, store, 8, len(names), time.Time{})

	for time.Since(run.begin) < time.Hour {
		run.step(period, period, func(version int) {
			for _, name := range names {
				store.put(flagsDir+name+".yaml", flagFile(version))
			}
		})

		last := setOf(run.drain(), "x.yaml")
		if last == nil || last.Kind != flagsource.KindSet {
			continue
		}

		for i, name := range names {
			version, err := strconv.Atoi(versionOf(last, flagsDir+name+".yaml"))
			if err == nil {
				run.seen(i, version)
			}
		}
	}

	pending, oldest := 0, time.Duration(0)

	for _, version := range run.served {
		for v := version; v < len(run.changed); v++ {
			pending++
			oldest = max(oldest, time.Since(run.changed[v]))
		}
	}

	run.finish(t)

	return run.worst, pending, oldest
}

// Forty files, eight readers, reads of 25 s, every file changes every 60 s or 120 s, for an hour: the store is slower
// than the changes. The reads start in the order of the longest wait, so no file starves for its place in the listing.
// Main (measured on the same store): the longest change-to-serve of any file is 220 s at 60 s and 160 s at 120 s, the
// same for every file, 136 and 80 changes pending at the end. A pass waits one bound (10 s) for a reader and the next
// starts one poll interval later (10 s), so the branch may be late by that much: 240 s and 180 s at most. The first and
// the last file of the listing differ by 25 s and 80 s (a file whose wait ended in one wave of reads against the next).
func TestSource_Run_OverloadedStoreServesNoFileLaterThanMainByMoreThanABound(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		period      time.Duration
		wantFirst   time.Duration
		wantLast    time.Duration
		wantMainMax time.Duration
		wantPending int
		wantOldest  time.Duration
	}{
		{name: "changes every 60 s", period: time.Minute, wantFirst: 145 * time.Second, wantLast: 170 * time.Second,
			wantMainMax: 220 * time.Second, wantPending: 88, wantOldest: 2 * time.Minute},
		{name: "changes every 120 s", period: 2 * time.Minute, wantFirst: 100 * time.Second,
			wantLast: 180 * time.Second, wantMainMax: 160 * time.Second, wantPending: 56, wantOldest: 2 * time.Minute},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				worst, pending, oldest := runOverload(t, tt.period)

				assert.Equal(t, tt.wantFirst, worst[0], "the first file of the listing")
				assert.Equal(t, tt.wantLast, worst[len(worst)-1], "the last file of the listing")
				assert.Equal(t, tt.wantLast, slices.Max(worst))
				assert.LessOrEqual(
					t,
					slices.Max(worst),
					tt.wantMainMax+2*fastPoll,
					"main's worst, a bound, an interval",
				)
				assert.LessOrEqual(t, tt.wantLast-tt.wantFirst, 80*time.Second, "the spread of the listing")
				assert.Equal(t, tt.wantPending, pending)
				assert.Equal(t, tt.wantOldest, oldest, "no change waits longer than that at the end")
			})
		})
	}
}

// The pass has two stages (the flag set files, then the flag files): the order of the first must survive the second.
// Twenty-four flag set files, each naming one flag file, four readers, reads of 25 s, every set file changes every
// 60 s from the tenth minute on: the store is slower than the changes in the first stage, and the second stage runs in
// every pass. A second stage that dropped the waits of the first would put every set file back at the same rank in each
// pass, and the last ones of the listing would never be read.
func TestSource_Run_OverloadedSetFilesKeepTheirOrderThroughTheFlagFileStage(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		const sets = 24

		bodies := map[string]string{}

		for i := range sets {
			bodies[fmt.Sprintf("%sf%02d.yaml", flagsDir, i)] = flagFile(1)
			bodies[fmt.Sprintf("%ss%02d.yaml", setsPrefix, i)] = setVersion(i, 1)
		}

		store := &delayStore{memStore: newMemStore(bodies), slowPrefix: setsPrefix, delay: 25 * time.Second}
		run := startOverload(t, store, 4, sets, time.Now().Add(30*time.Minute))

		for time.Since(run.begin) < time.Hour {
			run.step(10*time.Minute, time.Minute, func(version int) {
				for i := range sets {
					store.put(fmt.Sprintf("%ss%02d.yaml", setsPrefix, i), setVersion(i, version))
				}
			})

			for _, event := range run.drain() {
				var set, version int

				_, err := fmt.Sscanf(string(event.Bytes), "apiKeys: [key-%d-%d]", &set, &version)
				if event.Kind == flagsource.KindSet && err == nil {
					run.seen(set, version)
				}
			}
		}

		run.finish(t)

		assert.Equal(t, 200*time.Second, slices.Max(run.worst), "the longest change-to-serve of any set file")
		assert.Equal(t, 175*time.Second, slices.Min(run.worst), "the shortest: every set file is served about as late")
	})
}

// setVersion is the flag set file number n at version v: its key says both.
func setVersion(n, v int) string {
	return fmt.Sprintf("apiKeys: [key-%d-%d]\nflags:\n  - {key: flags/f%02d.yaml}\n", n, v, n)
}
