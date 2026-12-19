package resolver_test

import (
	"context"
	"fmt"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

const (
	absentRepeats = 1000
	segmentAttr   = "segment"
)

// switchStore answers from the provider that the test set last.
type switchStore struct {
	segment.NoCapabilities

	current atomic.Pointer[segment.MemoryProvider]
}

func (s *switchStore) Contains(ctx context.Context, lookups []segment.Lookup) error {
	err := s.current.Load().Contains(ctx, lookups)
	if err != nil {
		return fmt.Errorf("switch store: %w", err)
	}

	return nil
}

// TestResolver_AbsentSegment: a segment that does not exist and says missingKey unknown is Unknown and Absent (a
// healthy answer, not a failure of the store), counted as absent and not as unknown, with one WARN for 1,000 lookups
// and one INFO when the segment exists again. The lines carry the segment name only.
func TestResolver_AbsentSegment(t *testing.T) {
	t.Parallel()

	logger, logs := slogutil.NewObserver(slog.LevelDebug)
	ctx := logctx.With(context.Background(), logger)

	store := &switchStore{}
	store.current.Store(segment.NewMemoryProvider(nil).WithMissing(segment.MissingUnknown))

	rec := &segRecorder{}
	res := newResolver(t, store, &resolver.Options{Observer: rec})

	for range absentRepeats {
		lookups := []segment.Lookup{lk(segBeta, "alice")}

		require.NoError(t, res.Contains(ctx, lookups))
		require.Equal(t, segment.Unknown, lookups[0].State)
		require.True(t, lookups[0].Absent)
	}

	stats := rec.Snapshot()
	assert.Equal(t, uint64(absentRepeats), stats.Absent)
	assert.Zero(t, stats.Unknown)

	entries := logs.All()
	require.Len(t, entries, 1, logs.Dump())
	assert.Equal(t, slog.LevelWarn, entries[0].Level)
	assert.Equal(t, map[string]any{segmentAttr: segBeta}, entries[0].ContextMap())

	store.current.Store(segment.NewMemoryProvider(map[string][]string{segBeta: {"alice"}}))

	for range absentRepeats {
		lookups := []segment.Lookup{lk(segBeta, "alice")}

		require.NoError(t, res.Contains(ctx, lookups))
		require.Equal(t, segment.Member, lookups[0].State)
		require.False(t, lookups[0].Absent)
	}

	entries = logs.All()
	require.Len(t, entries, 2, logs.Dump())
	assert.Equal(t, slog.LevelInfo, entries[1].Level)
	assert.Equal(t, map[string]any{segmentAttr: segBeta}, entries[1].ContextMap())
}

// TestResolver_StoreFailureIsNotAbsent: a failed call leaves the lookups Unknown without Absent, so they stay a store
// error, and no absent line is written.
func TestResolver_StoreFailureIsNotAbsent(t *testing.T) {
	t.Parallel()

	logger, logs := slogutil.NewObserver(slog.LevelDebug)
	ctx := logctx.With(context.Background(), logger)

	store := betaStore()
	store.Fail()

	rec := &segRecorder{}
	res := newResolver(t, store, &resolver.Options{Observer: rec})
	lookups := []segment.Lookup{lk(segBeta, "alice")}

	require.Error(t, res.Contains(ctx, lookups))
	assert.Equal(t, segment.Unknown, lookups[0].State)
	assert.False(t, lookups[0].Absent)
	assert.Zero(t, rec.Snapshot().Absent)
	assert.Empty(t, logs.All(), logs.Dump())
}

// A Lookup that a caller reuses starts every call without the answer of the call before: a stale Absent and a stale
// State do not survive a call that times out, and the error is returned.
func TestResolver_ReusedLookupIsClearedByAFailingCall(t *testing.T) {
	t.Parallel()

	store := deafStore(t)
	res := newResolver(t, store, &resolver.Options{
		CallTimeout: time.Nanosecond,
		MaxOverdue:  100,
		Segments:    map[string]resolver.SegmentOptions{segBeta: {NoCache: true}},
	})

	lookups := []segment.Lookup{{Segment: segBeta, ID: "a", State: segment.Member, Absent: true}}

	err := res.Contains(context.Background(), lookups)

	require.ErrorIs(t, err, resolver.ErrWaiting)
	assert.False(t, lookups[0].Absent, "a stale Absent does not survive a failing call")
	assert.Equal(t, segment.Unknown, lookups[0].State)

	awaitEntered(t, store.entered, store.gate)
}
