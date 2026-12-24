package resolver_test

import (
	"context"
	"iter"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
)

type formatObserver struct {
	reasons []resolver.Reason
}

type hookedLogHandler struct {
	onHandle func()
}

type gatedHeldStore struct {
	segment.NoCapabilities

	entered  chan struct{}
	release  chan struct{}
	sizes    map[string]int
	scans    map[string]int
	gateName string
	mu       sync.Mutex
}

func (*formatObserver) ObserveCall(resolver.CallObservation) {}

func (o *formatObserver) ObserveSegment(obs resolver.SegmentObservation) {
	if obs.Failure != resolver.ReasonNone {
		o.reasons = append(o.reasons, obs.Failure)
	}
}

func (*formatObserver) ObserveBreaker(resolver.BreakerEvent) {}

func (*formatObserver) ObserveStoreFailure() {}

func (*hookedLogHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h *hookedLogHandler) Handle(context.Context, slog.Record) error {
	h.onHandle()

	return nil
}

func (h *hookedLogHandler) WithAttrs([]slog.Attr) slog.Handler { return h }

func (h *hookedLogHandler) WithGroup(string) slog.Handler { return h }

func (*gatedHeldStore) Contains(context.Context, []segment.Lookup) error { return nil }

func (s *gatedHeldStore) Size(_ context.Context, name string) (int, error) {
	s.mu.Lock()
	s.sizes[name]++
	s.mu.Unlock()

	return 1, nil
}

func (*gatedHeldStore) Version(context.Context, string) (string, error) { return "v", nil }

func (s *gatedHeldStore) Members(_ context.Context, name string) iter.Seq2[string, error] {
	s.mu.Lock()
	s.scans[name]++
	gate := name == s.gateName && s.entered != nil
	entered, release := s.entered, s.release
	s.mu.Unlock()

	return func(yield func(string, error) bool) {
		if gate {
			close(entered)
			<-release
		}

		yield("ada", nil)
	}
}

func (s *gatedHeldStore) counts(name string) (int, int) {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.sizes[name], s.scans[name]
}

func TestResolver_SetUnsupportedFormat(t *testing.T) {
	t.Parallel()

	const memberAda = "ada"

	obs := &formatObserver{}
	store := segmenttest.NewMemorySource(map[string][]string{
		segAlphaName: {memberAda},
	})

	res, err := resolver.New(store, &resolver.Options{
		Observer: obs,
		Segments: map[string]resolver.SegmentOptions{
			segAlphaName: {BreakerFailures: 1, TTL: time.Minute},
		},
	})
	require.NoError(t, err)

	// Warm the LRU cache first.
	lookups := []segment.Lookup{{Segment: segAlphaName, ID: memberAda}}
	require.NoError(t, res.Contains(t.Context(), lookups))
	assert.Equal(t, segment.Member, lookups[0].State)
	assert.Equal(t, 1, store.Calls(segmenttest.OpContains))

	// Marking unsupported clears cache and returns Unknown with ReasonUnsupportedFormat without calling store or breaker.
	res.SetUnsupportedFormat(segAlphaName, true)

	lookups = []segment.Lookup{{Segment: segAlphaName, ID: "ada"}}
	require.NoError(t, res.Contains(t.Context(), lookups))
	assert.Equal(t, segment.Unknown, lookups[0].State)
	assert.Equal(t, 1, store.Calls(segmenttest.OpContains), "must not call store while unsupported")
	assert.Equal(t, []resolver.Reason{resolver.ReasonUnsupportedFormat}, obs.reasons)

	status := res.Status().Segments[segAlphaName]
	assert.True(t, status.UnsupportedFormat)
	assert.Equal(t, resolver.BreakerClosed, status.Breaker)
	assert.Zero(t, status.Entries)
	assert.False(t, status.Held)

	// Restoring supported format resumes normal lookups.
	res.SetUnsupportedFormat(segAlphaName, false)

	lookups = []segment.Lookup{{Segment: segAlphaName, ID: "ada"}}
	require.NoError(t, res.Contains(t.Context(), lookups))
	assert.Equal(t, segment.Member, lookups[0].State)
	assert.Equal(t, 2, store.Calls(segmenttest.OpContains))
	assert.False(t, res.Status().Segments[segAlphaName].UnsupportedFormat)
}

func TestResolver_RefreshHeld_RechecksUnsupportedFormat(t *testing.T) {
	t.Parallel()

	const (
		segBeta   = "beta"
		memberAda = "ada"
	)

	tests := []struct {
		name           string
		target         string
		wantTargetSize int
		wantTargetScan int
	}{
		{name: "selected segment marked unsupported before read starts", target: segBeta},
		{
			name: "segment marked unsupported while its read is in flight", target: segAlphaName,
			wantTargetSize: 1, wantTargetScan: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			obs := &formatObserver{}
			store := &gatedHeldStore{
				entered:  make(chan struct{}),
				release:  make(chan struct{}),
				sizes:    map[string]int{},
				scans:    map[string]int{},
				gateName: segAlphaName,
			}

			holdOpts := resolver.SegmentOptions{Hold: true, MaxEntries: 4, Shards: 1, TTL: time.Minute}
			res, err := resolver.New(store, &resolver.Options{
				Observer: obs,
				Segments: map[string]resolver.SegmentOptions{
					segAlphaName: holdOpts,
					segBeta:      holdOpts,
				},
			})
			require.NoError(t, err)

			done := make(chan error, 1)

			go func() {
				done <- res.RefreshHeld(t.Context(), time.Unix(1, 0), store, store)
			}()

			<-store.entered
			res.SetUnsupportedFormat(tt.target, true)
			close(store.release)

			require.NoError(t, <-done)

			sizes, scans := store.counts(tt.target)
			assert.Equal(t, tt.wantTargetSize, sizes)
			assert.Equal(t, tt.wantTargetScan, scans)
			assert.False(t, res.Status().Segments[tt.target].Held)

			lookups := []segment.Lookup{{Segment: tt.target, ID: memberAda}}
			require.NoError(t, res.Contains(t.Context(), lookups))
			assert.Equal(t, segment.Unknown, lookups[0].State)
			assert.Equal(t, []resolver.Reason{resolver.ReasonUnsupportedFormat}, obs.reasons)
		})
	}
}

func TestResolver_Contains_RechecksUnsupportedFormatUnderRegisterLock(t *testing.T) {
	t.Parallel()

	const (
		segBeta   = "beta"
		memberAda = "ada"
	)

	obs := &formatObserver{}
	store := segmenttest.NewMemorySource(map[string][]string{
		segAlphaName: {memberAda},
	})

	res, err := resolver.New(store, &resolver.Options{
		Observer:   obs,
		MaxIDBytes: 4,
		Segments: map[string]resolver.SegmentOptions{
			segAlphaName: {TTL: time.Minute},
			segBeta:      {TTL: time.Minute},
		},
	})
	require.NoError(t, err)

	// Iteration 0 queues segAlphaName into pend while supported; iteration 1 triggers refuseOversized, whose logger
	// marks segAlphaName unsupported right before register acquires sst.mu.
	handler := &hookedLogHandler{onHandle: func() { res.SetUnsupportedFormat(segAlphaName, true) }}
	ctx := logctx.With(t.Context(), slog.New(handler))

	lookups := []segment.Lookup{
		{Segment: segAlphaName, ID: memberAda},
		{Segment: segBeta, ID: "oversized"},
	}
	require.NoError(t, res.Contains(ctx, lookups))

	assert.Equal(t, segment.Unknown, lookups[0].State)
	assert.Equal(t, segment.NotMember, lookups[1].State)
	assert.Equal(t, 0, store.Calls(segmenttest.OpContains))
	assert.Contains(t, obs.reasons, resolver.ReasonUnsupportedFormat)
	assert.Contains(t, obs.reasons, resolver.ReasonOversized)
}

func TestReason_String(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		want   string
		reason resolver.Reason
	}{
		{name: "overdue", reason: resolver.ReasonOverdue, want: "overdue"},
		{name: "unsupported format", reason: resolver.ReasonUnsupportedFormat, want: "unsupported_format"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, tt.reason.String())
		})
	}
}
