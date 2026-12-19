package segmentruntime_test

import (
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

const idsSnap = "snap"

const idsDoc = segHeader + "  - name: snap\n    connection: audiences\n    version: {key: w, interval: 1s}\n"

// idsRig is a snapshot segment "snap" on an in-memory store, served with the given normalization.
type idsRig struct {
	source  *segmenttest.MemorySource
	view    *segmentruntime.View
	catalog *segment.Catalog
	step    int
}

func newIDsRig(t *testing.T, normalize string, members []string) *idsRig {
	t.Helper()

	source := segmenttest.NewMemorySource(map[string][]string{idsSnap: members})
	env := &segmentruntime.Env{
		Binder:   &memBinder{source: source},
		Resolver: &bootstrap.SegmentResolver{Default: bootstrap.SegmentTuning{Normalize: normalize}},
	}
	set := buildAndCommit(t, viewBuilderWith(t, env), viewContent(t, idsDoc)).Runtime.FlagSets["a"]

	return &idsRig{source: source, view: set.Segments.View, catalog: set.Segments.Catalog}
}

// refresh runs one poll step of the view, at a moment later than the one before.
func (r *idsRig) refresh(t *testing.T) {
	t.Helper()

	r.step++

	require.NoError(t, r.view.RefreshVersions(t.Context(), time.Unix(1_000, 0).Add(time.Duration(r.step)*time.Minute)))
}

// asking runs readers that call ask until stop is called. A false from ask ends that reader and its text is returned
// by stop; failed says early whether a reader has stopped that way.
func asking(readers int, ask func() (string, bool)) (func() []string, func() bool) {
	var (
		wait sync.WaitGroup
		done = make(chan struct{})
		bad  = make(chan string, readers)
	)

	for range readers {
		wait.Go(func() {
			for {
				select {
				case <-done:
					return
				default:
				}

				if got, ok := ask(); !ok {
					bad <- got

					return
				}
			}
		})
	}

	stop := func() []string {
		close(done)
		wait.Wait()
		close(bad)

		var out []string
		for got := range bad {
			out = append(out, got)
		}

		return out
	}

	return stop, func() bool { return len(bad) > 0 }
}

// A snapshot lookup is asked of one generation of the held set: the normalised and the raw form are both asked of the
// set that a reload swaps in, so a member under either form is a member however the reloads fall.
func TestSnapshotLookup_BothFormsAreAskedOfOneGeneration(t *testing.T) {
	t.Parallel()

	const swaps = 3000

	rig := newIDsRig(t, bootstrap.NormalizeTrimLower, []string{memberAlice})
	rig.refresh(t)

	state, status, ok := rig.catalog.Answer(idsSnap, "Alice")
	require.True(t, ok)
	require.Equal(t, segment.Member, state)
	require.Equal(t, segment.StatusHealthy, status)

	stop, failed := asking(8, func() (string, bool) {
		got, _, _ := rig.catalog.Answer(idsSnap, "Alice")

		return got.String(), got == segment.Member
	})

	for i := 0; i < swaps && !failed(); i++ {
		// generation B holds only the raw form, generation A only the normalised one
		rig.source.Set(idsSnap, []string{[]string{"Alice", memberAlice}[i%2]})
		rig.refresh(t)
	}

	for _, got := range stop() {
		assert.Fail(t, "an answer that matches neither generation", "state %s", got)
	}
}

const (
	idsNever  = "never loaded"
	idsLoaded = "loaded"
	idsStale  = "stale"
)

// holderIn brings the snapshot holder of the rig to the named state.
func (r *idsRig) holderIn(t *testing.T, state string) {
	t.Helper()

	switch state {
	case idsLoaded:
		r.refresh(t)
	case idsStale:
		r.refresh(t)
		r.source.Fail(segmenttest.OpVersion, errStoreDown)

		require.Error(t, r.view.RefreshVersions(t.Context(), time.Unix(1_000, 0).Add(time.Hour)))
	}
}

// An id that names no member is not a member with a healthy status, whatever the state of the held set, and the set is
// not asked: with trimLower every blank id, the empty one too.
func TestSnapshotLookup_ABlankIDIsNotAMemberAndHealthy(t *testing.T) {
	t.Parallel()

	for _, holder := range []string{idsNever, idsLoaded, idsStale} {
		for _, id := range []string{"", " ", "   ", "\t", "\u00a0"} {
			t.Run(holder+"/"+strconv.Quote(id), func(t *testing.T) {
				t.Parallel()

				rig := newIDsRig(t, bootstrap.NormalizeTrimLower, []string{memberAlice, ""})
				rig.holderIn(t, holder)

				state, status, ok := rig.catalog.Answer(idsSnap, id)

				require.True(t, ok)
				assert.Equal(t, segment.NotMember, state)
				assert.Equal(t, segment.StatusHealthy, status, "refused by the relay: the holder is not asked")
			})
		}
	}
}

// With normalize none the id is used as sent: a set that holds the empty id has it as a member, and white space is an
// id like another.
func TestSnapshotLookup_WithoutNormalizationTheIDIsAsSent(t *testing.T) {
	t.Parallel()

	rig := newIDsRig(t, bootstrap.NormalizeNone, []string{memberAlice, ""})
	rig.holderIn(t, idsLoaded)

	empty, _, _ := rig.catalog.Answer(idsSnap, "")
	space, status, _ := rig.catalog.Answer(idsSnap, "  ")

	assert.Equal(t, segment.Member, empty)
	assert.Equal(t, segment.NotMember, space)
	assert.Equal(t, segment.StatusHealthy, status)
}

// An id over segments.resolver.maxIdBytes can never be stored, so a snapshot segment answers it as a lookup segment
// does: not a member with a healthy status, whatever the state of the held set, counted by the observer of the
// connection, and noted in the log once for 1,000 of them, with no id in the line.
func TestSnapshotLookup_AnOversizedIDIsNotAMemberAndHealthy(t *testing.T) {
	t.Parallel()

	const repeats = 1000

	for _, holder := range []string{idsNever, idsLoaded, idsStale} {
		t.Run(holder, func(t *testing.T) {
			t.Parallel()

			logger, logs := slogutil.NewObserver(slog.LevelDebug)
			counters := &resolver.Counters{}
			source := segmenttest.NewMemorySource(map[string][]string{idsSnap: {memberAlice}})
			env := &segmentruntime.Env{
				Binder: &memBinder{source: source}, Observer: counters, Logger: logger,
				Resolver: &bootstrap.SegmentResolver{MaxIDBytes: new(16)},
			}
			set := buildAndCommit(t, viewBuilderWith(t, env), viewContent(t, idsDoc)).Runtime.FlagSets["a"]
			rig := &idsRig{source: source, view: set.Segments.View, catalog: set.Segments.Catalog}
			rig.holderIn(t, holder)

			long := strings.Repeat("a", 17)

			for range repeats {
				state, status, ok := rig.catalog.Answer(idsSnap, long)

				require.True(t, ok)
				require.Equal(t, segment.NotMember, state)
				require.Equal(t, segment.StatusHealthy, status)
			}

			assert.Equal(t, uint64(repeats), counters.Snapshot().Oversized)

			entries := logs.All()
			require.Len(t, entries, 1, logs.Dump())
			assert.Equal(t, slog.LevelWarn, entries[0].Level)
			assert.Equal(t, map[string]any{"segment": idsSnap, "length": int64(17), "limit": int64(16)},
				entries[0].ContextMap())
			assert.NotContains(t, logs.Dump(), long)

			_, _, _ = rig.catalog.Answer(idsSnap, strings.Repeat("a", 16))

			assert.Equal(t, uint64(repeats), counters.Snapshot().Oversized, "an id at the limit is not refused")
		})
	}
}
