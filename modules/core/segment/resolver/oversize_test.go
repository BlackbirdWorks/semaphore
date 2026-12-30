package resolver_test

import (
	"context"
	"log/slog"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

const oversizeRepeats = 1000

// TestResolver_OversizedID: an id over MaxIDBytes can never be stored, so it is not a member with an answered status
// (the lookup is no store error, onError is not reached), nothing is sent to the store, every one is counted, and the
// log has one warning for 1,000 of them, with the segment, the length and the limit and never the id.
func TestResolver_OversizedID(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		id         string
		opts       resolver.SegmentOptions
		wantLength int
	}{
		{name: "plain id", id: strings.Repeat("a", 600), wantLength: 600},
		{
			name: "trimLower id that grows when it is lowered",
			opts: resolver.SegmentOptions{Normalize: resolver.NormalizeTrimLower},
			id:   strings.Repeat("Ⱥ", 300), wantLength: 600,
		},
		{name: "raw id far over the limit", id: strings.Repeat("a", 5000), wantLength: 5000},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			logger, logs := slogutil.NewObserver(slog.LevelDebug)
			ctx := logctx.With(context.Background(), logger)
			store := betaStore()
			rec := &segRecorder{}
			res := newResolver(t, store, &resolver.Options{
				Observer: rec, Segments: map[string]resolver.SegmentOptions{segBeta: tt.opts},
			})

			for range oversizeRepeats {
				lookups := []segment.Lookup{lk(segBeta, tt.id)}

				require.NoError(t, res.Contains(ctx, lookups))
				require.Equal(t, segment.NotMember, lookups[0].State)
			}

			stats := rec.Snapshot()
			assert.Equal(t, uint64(oversizeRepeats), stats.Oversized)
			assert.Zero(t, stats.Unknown)
			assert.Zero(t, stats.StoreCalls)
			assert.Empty(t, store.callList())

			entries := logs.All()
			require.Len(t, entries, 1, logs.Dump())
			assert.Equal(t, slog.LevelWarn, entries[0].Level)
			assert.Equal(t, map[string]any{
				"segment": segBeta, "length": int64(tt.wantLength), "limit": int64(resolver.DefaultMaxIDBytes),
			}, entries[0].ContextMap())
			assert.NotContains(t, logs.Dump(), tt.id[:20])
		})
	}
}

// A log writer that is stuck on the line of an oversized id does not hold up the shutdown: no lock is held while the
// line is written.
func TestResolver_OversizedIDStuckLine(t *testing.T) {
	t.Parallel()

	long := strings.Repeat("a", 600)

	tests := []struct {
		name      string
		ids       []string
		wantState []segment.State
	}{
		{name: "an oversized id alone", ids: []string{long}, wantState: []segment.State{segment.NotMember}},
		{
			name: "with an id that the store is asked for", ids: []string{long, idAlice},
			wantState: []segment.State{segment.NotMember, segment.Member},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			writer := &stuckWriter{
				stuck:   "longer than segments.resolver.maxIdBytes",
				entered: make(chan struct{}, 1),
				release: make(chan struct{}),
			}
			release := sync.OnceFunc(func() { close(writer.release) })
			ctx := logctx.With(t.Context(), slog.New(slog.NewTextHandler(writer, nil)))
			res := newResolver(t, betaStore(), &resolver.Options{})

			t.Cleanup(release)

			lookups := make([]segment.Lookup, 0, len(tt.ids))
			for _, id := range tt.ids {
				lookups = append(lookups, lk(segBeta, id))
			}

			told := make(chan error, 1)

			go func() { told <- res.Contains(ctx, lookups) }()

			<-writer.entered

			require.NoError(t, res.Shutdown(t.Context()), "while the line is stuck")

			release()
			require.NoError(t, <-told)

			states := make([]segment.State, 0, len(lookups))
			for i := range lookups {
				states = append(states, lookups[i].State)
			}

			assert.Equal(t, tt.wantState, states)
		})
	}
}
