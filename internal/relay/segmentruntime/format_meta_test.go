package segmentruntime_test

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
)

type syncBuf struct {
	buf bytes.Buffer
	mu  sync.Mutex
}

func (b *syncBuf) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	n, err := b.buf.Write(p)
	if err != nil {
		return n, fmt.Errorf("write buffer: %w", err)
	}

	return n, nil
}

func (b *syncBuf) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.buf.String()
}

func newMetaPoller(t *testing.T, view *segmentruntime.View, logger *slog.Logger) func() {
	t.Helper()

	ctx, cancel := context.WithCancel(t.Context())
	tick := make(chan struct{})
	idle := make(chan struct{}, 1)
	done := make(chan struct{})

	go func() {
		defer close(done)

		segmentruntime.RunVersions(ctx, func() []*segmentruntime.View { return []*segmentruntime.View{view} },
			&segmentruntime.Poll{
				Tick:   5 * time.Second,
				Logger: logger,
				OnIdle: func(string) {
					select {
					case idle <- struct{}{}:
					default:
					}
				},
				Wait: func(ctx context.Context, _ time.Duration) error {
					select {
					case <-tick:
						return nil
					case <-ctx.Done():
						return ctx.Err()
					}
				},
			})
	}()

	t.Cleanup(func() {
		cancel()
		<-done
	})

	return func() {
		tick <- struct{}{}

		<-idle
	}
}

func TestView_UnsupportedFormatAndMismatches(t *testing.T) {
	t.Parallel()

	t.Run("snapshot keeps last good set stale and logs transition once", func(t *testing.T) {
		t.Parallel()

		source := newMetaSource()
		source.write(metaSnap, 1, memberAlice)

		var buf syncBuf

		logger := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelInfo}))
		view := metaView(t, source, snapDef(""))
		step := newMetaPoller(t, view, logger)

		// First poll loads memberAlice at format 1.
		step()

		// Transition to unsupported format 2; update store members to prove snapshot is not pulled.
		source.Set(metaSnap, []string{"bob"})
		source.setMeta(metaSnap, &segment.SDKMeta{Format: 2, FormatUnsupported: true})
		step()
		step()

		healthy, failing := view.Health()
		assert.Equal(t, 0, healthy)
		assert.Equal(t, 1, failing)

		snapMembers, snapOK := view.SnapshotMembers(metaSnap)
		require.True(t, snapOK)
		require.NotNil(t, snapMembers.Set)
		assert.True(t, snapMembers.Set.Contains(memberAlice))
		assert.False(t, snapMembers.Set.Contains("bob"))

		assert.Equal(t, 1, strings.Count(buf.String(), "uses an unsupported metadata format"))
		assert.Contains(t, buf.String(), "format=2")
		assert.Contains(t, buf.String(), "supportedFormat=1")

		bindings := segmentruntime.Bindings([]*segmentruntime.View{view})
		assert.Equal(t, []segmentruntime.ConnectionFormatCount{{Connection: "audiences", Unsupported: 1}},
			bindings.UnsupportedFormat)

		status := view.SnapshotStatus()[metaSnap]
		assert.True(t, status.SDK.FormatUnsupported)
		assert.Equal(t, "2", status.SDK.Format)

		// Deleting metadata emits recovery INFO and clears unsupported count.
		source.dropMeta(metaSnap)
		step()
		assert.Equal(t, 1, strings.Count(buf.String(), "metadata format is supported again"))

		bindings = segmentruntime.Bindings([]*segmentruntime.View{view})
		assert.Equal(t, []segmentruntime.ConnectionFormatCount{{Connection: "audiences", Unsupported: 0}},
			bindings.UnsupportedFormat)

		// Never-loaded snapshot with format 2 reports StatusStoreError.
		freshSource := newMetaSource()
		freshSource.setMeta(metaSnap, &segment.SDKMeta{Format: 2, FormatUnsupported: true})
		freshView := metaView(t, freshSource, snapDef(""))
		freshStep := newMetaPoller(t, freshView, logger)
		freshStep()

		_, ok := freshView.SnapshotStatus()[metaSnap]
		assert.True(t, ok)

		_, failing = freshView.Health()
		assert.Equal(t, 1, failing)
	})

	t.Run("lookup unsupported answers unknown without calling store", func(t *testing.T) {
		t.Parallel()

		source := newMetaSource()
		source.setMeta(metaLookup, &segment.SDKMeta{Format: 2, FormatUnsupported: true})

		lookupDoc := "  - name: " + metaLookup + "\n    connection: audiences\n    mode: lookup\n"
		view := metaView(t, source, lookupDoc)

		var buf syncBuf

		logger := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelInfo}))
		step := newMetaPoller(t, view, logger)
		step()

		before := source.Calls(segmenttest.OpContains)
		lookups := []segment.Lookup{{Segment: metaLookup, ID: memberAlice}}
		require.NoError(t, view.Contains(t.Context(), lookups))
		assert.Equal(t, segment.Unknown, lookups[0].State)
		assert.Equal(t, before, source.Calls(segmenttest.OpContains))

		meta := view.LookupSDKMeta()[metaLookup]
		assert.True(t, meta.FormatUnsupported)
		assert.Equal(t, "2", meta.Format)
	})

	t.Run("writer setting mismatches warn once, sanitize tokens, and never alter answers", func(t *testing.T) {
		t.Parallel()

		source := newMetaSource()
		source.Set(metaLookup, []string{memberAlice})
		source.setMeta(metaLookup, &segment.SDKMeta{
			Version: 1, UpdatedAt: time.Date(2026, 12, 9, 14, 0, 0, 0, time.UTC),
			Format: 1, Normalize: "trimLower", MaxIDBytes: 256, HasMaxIDBytes: true,
			Layout: "keys", Mode: "snapshot",
		})

		lookupDoc := "  - name: " + metaLookup + "\n    connection: audiences\n    mode: lookup\n"
		view := metaView(t, source, lookupDoc)

		var buf syncBuf

		logger := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelInfo}))
		step := newMetaPoller(t, view, logger)
		step()
		step()

		assert.Equal(t, 1, strings.Count(buf.String(), "writer setting differs"))

		got := view.LookupSDKMeta()[metaLookup]
		assert.Len(t, got.Mismatches, 4)

		// Evaluation answer is unaffected by mismatches.
		lookups := []segment.Lookup{{Segment: metaLookup, ID: memberAlice}}
		require.NoError(t, view.Contains(t.Context(), lookups))
		assert.Equal(t, segment.Member, lookups[0].State)

		// Raw store text is sanitized to "invalid".
		source.setMeta(metaLookup, &segment.SDKMeta{
			Version: 2, UpdatedAt: time.Date(2026, 12, 9, 14, 1, 0, 0, time.UTC),
			Format: 1, Normalize: "secret value!",
		})
		step()
		assert.NotContains(t, buf.String(), "secret value!")
		assert.Equal(t, "invalid", view.LookupSDKMeta()[metaLookup].Mismatches[0].Writer)

		// Matching settings log recovery INFO.
		source.setMeta(metaLookup, &segment.SDKMeta{
			Version: 3, UpdatedAt: time.Date(2026, 12, 9, 14, 2, 0, 0, time.UTC),
			Format: 1, Normalize: "none", MaxIDBytes: 512, HasMaxIDBytes: true,
			Layout: "set", Mode: string(segment.ModeLookup),
		})
		step()
		assert.Equal(t, 1, strings.Count(buf.String(), "segment writer settings match the relay configuration again"))
		assert.Empty(t, view.LookupSDKMeta()[metaLookup].Mismatches)
	})
}
