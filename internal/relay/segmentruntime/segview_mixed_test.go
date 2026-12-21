package segmentruntime_test

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
)

// mixedView is a view of the lookup segments s0 and s1 on the connection c0, and, when snapshot is true, of the
// snapshot segment snap on the connection c1: two groups, one of them with lookups only.
func mixedView(tb testing.TB, snapshot bool, binder segmentruntime.Binder) *segmentruntime.View {
	tb.Helper()

	table := segmentruntime.StoreTable{}

	var doc strings.Builder

	_, _ = doc.WriteString(segHeader)

	for _, name := range []string{"c0", "c1"} {
		table[name] = segmentruntime.Store{Kind: kindRedis, Capabilities: bothStore()}
	}

	for k := range 2 {
		_, _ = fmt.Fprintf(&doc, "  - name: s%d\n    connection: c0\n    mode: lookup\n", k)
	}

	if snapshot {
		_, _ = doc.WriteString("  - name: snap\n    connection: c1\n    mode: snapshot\n")
	}

	builder := flagruntime.NewBuilder(newService(tb), flagruntime.BuilderOptions{
		SegmentStores: table, Segments: &segmentruntime.Env{Binder: binder},
	})

	built, err := builder.Build(context.Background(), viewContent(tb, doc.String()))
	require.NoError(tb, err)

	builder.Commit(built)

	return built.Runtime.FlagSets["a"].Segments.View
}

// A view with a snapshot group beside its one lookup group answers every call as the view without it does: the same
// states, the same round trips to the store, the same error.
func TestView_Contains_SnapshotGroupBesideOneLookupGroup(t *testing.T) {
	t.Parallel()

	tests := []struct {
		fail    error
		name    string
		lookups []segment.Lookup
	}{
		{name: "one lookup", lookups: []segment.Lookup{{Segment: "s0", ID: "u1"}}},
		{name: "many, on both segments", lookups: []segment.Lookup{
			{Segment: "s0", ID: "u1"}, {Segment: "s1", ID: "u2"}, {Segment: "s0", ID: "u3"}, {Segment: "s0", ID: "u1"},
		}},
		{name: "a segment that is not served", lookups: []segment.Lookup{
			{Segment: "s0", ID: "u1"}, {Segment: "nope", ID: "u1"},
		}},
		{name: "the snapshot segment is not a lookup", lookups: []segment.Lookup{
			{Segment: "snap", ID: "u1"}, {Segment: "s1", ID: "u1"},
		}},
		{name: "the store fails", lookups: []segment.Lookup{{Segment: "s0", ID: "u1"}}, fail: errStoreRefused},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var (
				states [2][]segment.State
				trips  [2]int64
				errs   [2]error
			)

			for side, snapshot := range []bool{false, true} {
				binder := &multiBinder{stores: newStores(2, 0), bound: time.Second}
				binder.stores["c0"].fail = tt.fail

				view := mixedView(t, snapshot, binder)
				lookups := slices.Clone(tt.lookups)

				errs[side] = view.Contains(context.Background(), lookups)
				states[side], trips[side] = statesOf(lookups), binder.stores["c0"].trips.Load()

				assert.Zero(t, binder.stores["c1"].trips.Load(), "the snapshot connection is never asked")
			}

			assert.Equal(t, states[0], states[1])
			assert.Equal(t, trips[0], trips[1])

			if tt.fail != nil {
				require.ErrorIs(t, errs[0], tt.fail)
				require.ErrorIs(t, errs[1], tt.fail)

				return
			}

			require.NoError(t, errs[0])
			require.NoError(t, errs[1])
		})
	}
}

// BenchmarkViewContainsSnapshotBeside is one lookup of a view with a snapshot group beside its one lookup group.
func BenchmarkViewContainsSnapshotBeside(b *testing.B) {
	binder := &multiBinder{stores: newStores(2, 0), bound: time.Second}
	view := mixedView(b, true, binder)
	lookups := make([]segment.Lookup, 2)

	b.ReportAllocs()

	for iter := 0; b.Loop(); iter++ {
		for k := range lookups {
			lookups[k] = segment.Lookup{Segment: fmt.Sprintf("s%d", k), ID: fmt.Sprintf("u%d-%d", iter, k)}
		}

		//nolint:errcheck // benchmark measures steady-state call
		_ = view.Contains(context.Background(), lookups)
	}
}
