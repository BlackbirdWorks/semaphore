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

type countingMetaSource struct {
	*metaSource

	mu       sync.Mutex
	versions int
}

type metaSourceBinder struct {
	source *countingMetaSource
	base   *metaBinder
	noMeta bool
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
		assert.Equal(t, []segmentruntime.ConnectionFormatCount{{Connection: connAudiences, Unsupported: 1}},
			bindings.UnsupportedFormat)

		status := view.SnapshotStatus()[metaSnap]
		assert.True(t, status.SDK.FormatUnsupported)
		assert.Equal(t, "2", status.SDK.Format)

		// Deleting metadata emits recovery INFO and clears unsupported count.
		source.dropMeta(metaSnap)
		step()
		assert.Equal(t, 1, strings.Count(buf.String(), "metadata format is supported again"))

		bindings = segmentruntime.Bindings([]*segmentruntime.View{view})
		assert.Equal(t, []segmentruntime.ConnectionFormatCount{{Connection: connAudiences, Unsupported: 0}},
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

		// Unknown ASCII identifier tokens for fixed-set fields sanitize to "invalid".
		source.setMeta(metaLookup, &segment.SDKMeta{
			Version: 2, UpdatedAt: time.Date(2026, 12, 9, 14, 1, 0, 0, time.UTC),
			Format: 1, Normalize: "weird", Layout: "bogus", Mode: "other",
		})
		step()
		assert.NotContains(t, buf.String(), "weird")
		assert.NotContains(t, buf.String(), "bogus")
		assert.NotContains(t, buf.String(), "other")

		for _, mismatch := range view.LookupSDKMeta()[metaLookup].Mismatches {
			assert.Equal(t, "invalid", mismatch.Writer)
		}

		assert.Len(t, view.LookupSDKMeta()[metaLookup].Mismatches, 3)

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

func (c *countingMetaSource) Version(ctx context.Context, name string) (string, error) {
	c.mu.Lock()
	c.versions++
	c.mu.Unlock()

	ver, err := c.metaSource.Version(ctx, name)
	if err != nil {
		return "", fmt.Errorf("version: %w", err)
	}

	return ver, nil
}

func (c *countingMetaSource) versionCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.versions
}

func TestView_LookupVersionIntervalAndMetaPolling(t *testing.T) {
	t.Parallel()

	t.Run("declared version.interval of 1m is not clamped to 5s", func(t *testing.T) {
		t.Parallel()

		base := newMetaSource()
		base.writeKeyed("k1", memberAlice)
		src := &countingMetaSource{metaSource: base}
		doc := "  - name: " + metaKeyed + "\n    connection: audiences\n    mode: lookup\n" +
			"    version: {key: ver, interval: 1m}\n"

		binder := &metaBinder{source: base}
		view := metaViewFromSource(t, binder, src, doc)
		step := newMetaPoller(t, view, slog.New(slog.DiscardHandler))

		// 7 ticks of 5s: t = 5s, 10s, ..., 35s (30s after first poll).
		for range 7 {
			step()
		}

		assert.Equal(t, 1, src.versionCount())
		assert.Equal(t, 7, base.refreshCount())

		// 6 more ticks of 5s: t = 65s (60s after first poll).
		for range 6 {
			step()
		}

		assert.Equal(t, 2, src.versionCount())
		assert.Equal(t, 13, base.refreshCount())
	})

	t.Run("metadata-only lookup polls metadata every 5s without version key calls", func(t *testing.T) {
		t.Parallel()

		base := newMetaSource()
		src := &countingMetaSource{metaSource: base}
		doc := "  - name: " + metaLookup + "\n    connection: audiences\n    mode: lookup\n    lru: {enabled: false}\n"
		binder := &metaBinder{source: base}
		view := metaViewFromSource(t, binder, src, doc)
		step := newMetaPoller(t, view, slog.New(slog.DiscardHandler))

		for range 3 {
			step()
		}

		assert.Equal(t, 0, src.versionCount())
		assert.Equal(t, 3, base.refreshCount())
	})

	t.Run("snapshot and lookup on same binding read metadata once per pass", func(t *testing.T) {
		t.Parallel()

		base := newMetaSource()
		base.write(metaSnap, 1, memberAlice)
		base.writeKeyed("k1", memberAlice)
		src := &countingMetaSource{metaSource: base}
		doc := snapDef("    version: {key: ver, interval: 5s}\n") +
			"  - name: " + metaKeyed + "\n    connection: audiences\n    mode: lookup\n" +
			"    version: {key: ver, interval: 1m}\n"
		binder := &metaBinder{source: base}
		view := metaViewFromSource(t, binder, src, doc)
		step := newMetaPoller(t, view, slog.New(slog.DiscardHandler))

		for range 4 {
			step()
		}

		assert.Equal(t, 4, base.refreshCount())
		// Snapshot calls Version on each of the 4 passes; lookup only on pass 1 (not on passes 2-4).
		assert.Equal(t, 5, src.versionCount())
	})
}

func TestBindings_UnsupportedFormatDeduplicatedPerConnection(t *testing.T) {
	t.Parallel()

	source := newMetaSource()
	source.setMeta(metaSnap, &segment.SDKMeta{Format: 2, FormatUnsupported: true})

	viewA := metaView(t, source, snapDef(""))
	viewB := metaView(t, source, snapDef("    refresh: 2m\n"))

	stepA := newMetaPoller(t, viewA, slog.New(slog.DiscardHandler))
	stepB := newMetaPoller(t, viewB, slog.New(slog.DiscardHandler))

	stepA()
	stepB()

	status := segmentruntime.Bindings([]*segmentruntime.View{viewA, viewB})
	assert.Equal(t, []segmentruntime.ConnectionFormatCount{{Connection: connAudiences, Unsupported: 1}},
		status.UnsupportedFormat)
}

func (b *metaSourceBinder) Bind(
	conn string, defs []segmentruntime.BoundDefinition,
) (*segmentruntime.Binding, error) {
	binding, err := b.base.Bind(conn, defs)
	if err != nil {
		return nil, fmt.Errorf("bind: %w", err)
	}

	binding.Provider = b.source
	binding.Versioner = b.source
	binding.Source = b.source

	if b.noMeta {
		binding.Meta = nil
	} else {
		binding.Meta = b.source
	}

	return binding, nil
}

func metaViewFromSource(
	t *testing.T, base *metaBinder, src *countingMetaSource, doc string,
) *segmentruntime.View {
	t.Helper()

	builder := viewBuilderWith(t, lifeEnv(&metaSourceBinder{source: src, base: base}))

	return buildAndCommit(t, builder, viewContent(t, segHeader+doc)).Runtime.FlagSets["a"].Segments.View
}

func TestView_MetadataStatusEdgeCases(t *testing.T) {
	t.Parallel()

	var nilView *segmentruntime.View
	assert.Nil(t, nilView.LookupSDKMeta())

	source := newMetaSource()
	lookupDoc := "  - name: " + metaLookup + "\n    connection: audiences\n    mode: lookup\n"

	builder := viewBuilderWith(t, lifeEnv(&metaSourceBinder{
		source: &countingMetaSource{metaSource: source},
		base:   &metaBinder{source: source},
		noMeta: true,
	}))
	bareView := buildAndCommit(t, builder, viewContent(t, segHeader+snapDef("    version: {key: ver}\n")+lookupDoc)).
		Runtime.FlagSets["a"].Segments.View

	assert.Equal(t, segmentruntime.VersionFromKey, bareView.SnapshotStatus()[metaSnap].VersionSource)
	assert.Nil(t, bareView.LookupSDKMeta())

	// Lookup view with Meta != nil before any metadata exists returns nil.
	emptyLookupView := metaView(t, newMetaSource(), lookupDoc)
	assert.Nil(t, emptyLookupView.LookupSDKMeta())
}
