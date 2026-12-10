package segmentruntime_test

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
)

const (
	metaSnap   = "meta-snap"
	metaLookup = "meta-lookup"
)

var errMetaBad = errors.New("the segment metadata is malformed")

// metaSource is a store that follows the metadata of the segment writer: the version of a segment is the version of
// its metadata, and the error ErrNoVersion while it has none, as the Valkey provider answers.
type metaSource struct {
	*segmenttest.MemorySource

	stored     map[string]segment.SDKMeta
	seen       map[string]segment.SDKMeta
	refreshErr error
	mu         sync.Mutex
	refreshes  int
}

func newMetaSource() *metaSource {
	return &metaSource{
		MemorySource: segmenttest.NewMemorySource(map[string][]string{
			metaSnap: {memberAlice}, metaLookup: {memberAlice},
		}),
		stored: map[string]segment.SDKMeta{}, seen: map[string]segment.SDKMeta{},
	}
}

func (m *metaSource) RefreshMeta(context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.refreshes++
	m.seen = maps.Clone(m.stored)

	return m.refreshErr
}

func (m *metaSource) MetaOf(name string) (segment.SDKMeta, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()

	meta, ok := m.seen[name]

	return meta, ok
}

func (m *metaSource) Version(_ context.Context, name string) (string, error) {
	meta, ok := m.MetaOf(name)
	if !ok {
		return "", fmt.Errorf("%w: %q", segment.ErrNoVersion, name)
	}

	return fmt.Sprintf("m:%d", meta.Version), nil
}

// write is what the segment writer does: the members and the metadata change.
func (m *metaSource) write(name string, version int64, ids ...string) {
	m.Set(name, ids)

	m.mu.Lock()
	defer m.mu.Unlock()

	m.stored[name] = segment.SDKMeta{
		Version: version, UpdatedAt: time.Date(2026, 12, 1, 10, 0, int(version), 0, time.UTC),
		Members: int64(len(ids)), HasMembers: true,
	}
}

func (m *metaSource) setMeta(name string, meta segment.SDKMeta) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.stored[name] = meta
}

func (m *metaSource) dropMeta(name string) {
	m.mu.Lock()
	defer m.mu.Unlock()

	delete(m.stored, name)
}

func (m *metaSource) refreshCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()

	return m.refreshes
}

type metaBinder struct{ source *metaSource }

func (b *metaBinder) Bind(
	_ string, _ segment.MissingKey, _ []segmentruntime.BoundDefinition,
) (*segmentruntime.Binding, error) {
	return &segmentruntime.Binding{
		Provider: b.source, Versioner: b.source, Source: b.source, Meta: b.source,
	}, nil
}

func snapDef(extra string) string {
	return "  - name: " + metaSnap + "\n    connection: audiences\n    mode: snapshot\n" + extra
}

func metaView(t *testing.T, source *metaSource, doc string) *segmentruntime.View {
	t.Helper()

	builder := viewBuilderWith(t, lifeEnv(&metaBinder{source: source}))

	return buildAndCommit(t, builder, viewContent(t, segHeader+doc)).Runtime.FlagSets["a"].Segments.View
}

// A snapshot segment that declares no version follows the version of the metadata: the set is pulled once, and again
// only when the version moved (also when it went back). Without metadata it is pulled at every refresh as before, and
// it follows the metadata again when it appears.
func TestView_SnapshotFollowsTheMetadataVersion(t *testing.T) {
	t.Parallel()

	start := time.Unix(1_000, 0)
	source := newMetaSource()
	view := metaView(t, source, snapDef(""))

	steps := []struct {
		act         func()
		name        string
		wantSource  segmentruntime.VersionSource
		wantPulls   int
		wantRefresh int
		wantVersion int64
	}{
		{
			name: "a written segment: pulled once", act: func() { source.write(metaSnap, 1, memberAlice) },
			wantPulls: 1, wantRefresh: 1, wantSource: segmentruntime.VersionFromSDK, wantVersion: 1,
		},
		{
			name: "nothing changed: not pulled", act: func() {}, wantPulls: 1, wantRefresh: 2,
			wantSource: segmentruntime.VersionFromSDK, wantVersion: 1,
		},
		{
			name: "the writer changed it: pulled", act: func() { source.write(metaSnap, 2, memberBob) },
			wantPulls: 2, wantRefresh: 3, wantSource: segmentruntime.VersionFromSDK, wantVersion: 2,
		},
		{
			name: "a token that goes back is a change", act: func() { source.write(metaSnap, 1, memberAlice) },
			wantPulls: 3, wantRefresh: 4, wantSource: segmentruntime.VersionFromSDK, wantVersion: 1,
		},
		{
			name: "the metadata is gone: pulled at every refresh", act: func() { source.dropMeta(metaSnap) },
			wantPulls: 4, wantRefresh: 5,
		},
		{name: "still gone", act: func() {}, wantPulls: 5, wantRefresh: 6},
		{
			name: "the metadata appears: followed again", act: func() { source.write(metaSnap, 7, memberBob) },
			wantPulls: 6, wantRefresh: 7, wantSource: segmentruntime.VersionFromSDK, wantVersion: 7,
		},
		{
			name: "and then quiet", act: func() {}, wantPulls: 6, wantRefresh: 8,
			wantSource: segmentruntime.VersionFromSDK, wantVersion: 7,
		},
	}

	for i, step := range steps {
		step.act()

		require.NoError(t, view.RefreshVersions(t.Context(), start.Add(time.Duration(i)*5*time.Second)), step.name)

		assert.Equal(t, step.wantPulls, source.Calls(segmenttest.OpMembers), step.name+": pulls")
		assert.Equal(t, step.wantRefresh, source.refreshCount(), step.name+": metadata reads")

		status := view.SnapshotStatus()[metaSnap]
		assert.Equal(t, step.wantSource, status.VersionSource, step.name+": source")

		if step.wantSource == "" {
			assert.Zero(t, status.SDK, step.name+": no metadata")

			continue
		}

		assert.Equal(t, step.wantVersion, status.SDK.Version, step.name+": version")
	}
}

// What the relay saw of the writer is in the status: the version, the time (UTC), the count when there is one, and
// the pending mark; a version that the definition declares wins and the metadata is not read for it.
func TestView_SnapshotStatus(t *testing.T) {
	t.Parallel()

	updated := time.Date(2026, 12, 1, 10, 0, 0, 0, time.FixedZone("x", 3600))
	members := int64(2)

	tests := []struct {
		meta        *segment.SDKMeta
		name        string
		extra       string
		wantStatus  segmentruntime.SnapshotStatus
		wantRefresh int
	}{
		{
			name: "the writer's version, with the count",
			meta: &segment.SDKMeta{Version: 4, UpdatedAt: updated, Members: 2, HasMembers: true},
			wantStatus: segmentruntime.SnapshotStatus{
				VersionSource: segmentruntime.VersionFromSDK,
				SDK:           segmentruntime.SDKMetaStatus{Version: 4, UpdatedAt: updated.UTC(), Members: &members},
			},
			wantRefresh: 1,
		},
		{
			name: "no count, a change that is not announced",
			meta: &segment.SDKMeta{Version: 5, UpdatedAt: updated, Pending: true},
			wantStatus: segmentruntime.SnapshotStatus{
				VersionSource: segmentruntime.VersionFromSDK,
				SDK:           segmentruntime.SDKMetaStatus{Version: 5, UpdatedAt: updated.UTC(), Pending: true},
			},
			wantRefresh: 1,
		},
		{name: "no metadata", wantStatus: segmentruntime.SnapshotStatus{}, wantRefresh: 1},
		{
			name: "a declared key wins", extra: "    version: {key: ver}\n",
			meta:       &segment.SDKMeta{Version: 4, UpdatedAt: updated},
			wantStatus: segmentruntime.SnapshotStatus{VersionSource: segmentruntime.VersionFromKey},
		},
		{
			name: "a declared value wins", extra: "    version: {value: v1}\n",
			meta:       &segment.SDKMeta{Version: 4, UpdatedAt: updated},
			wantStatus: segmentruntime.SnapshotStatus{VersionSource: segmentruntime.VersionFromValue},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			source := newMetaSource()
			if tt.meta != nil {
				source.setMeta(metaSnap, *tt.meta)
			}

			view := metaView(t, source, snapDef(tt.extra))
			require.NoError(t, view.RefreshVersions(t.Context(), time.Unix(1_000, 0)))

			assert.Equal(t, tt.wantStatus, view.SnapshotStatus()[metaSnap])
			assert.Equal(t, tt.wantRefresh, source.refreshCount(), "metadata reads")
		})
	}
}

// A metadata that cannot be decoded is reported once while it lasts, and the segment is read as one with none.
func TestView_ABadMetadataIsReportedOnce(t *testing.T) {
	t.Parallel()

	start := time.Unix(1_000, 0)
	source := newMetaSource()
	source.refreshErr = fmt.Errorf("%w: segment %q", errMetaBad, metaSnap)

	view := metaView(t, source, snapDef(""))

	first := view.RefreshVersions(t.Context(), start)
	require.ErrorIs(t, first, errMetaBad)
	assert.Equal(t, 1, source.Calls(segmenttest.OpMembers))

	require.NoError(t, view.RefreshVersions(t.Context(), start.Add(5*time.Second)),
		"the same failure is not reported again")
	assert.Equal(t, 2, source.Calls(segmenttest.OpMembers), "read as one with no metadata: pulled at every refresh")

	source.refreshErr = nil

	require.NoError(t, view.RefreshVersions(t.Context(), start.Add(10*time.Second)))

	source.refreshErr = fmt.Errorf("%w: segment %q", errMetaBad, metaSnap)
	require.ErrorIs(t, view.RefreshVersions(t.Context(), start.Add(15*time.Second)), errMetaBad,
		"a new failure is reported")
}

// A lookup segment is left out: a change of its metadata drops neither its cache nor its held set, and the metadata of
// a connection with lookup segments only is never read.
func TestView_LookupSegmentsDoNotFollowTheMetadata(t *testing.T) {
	t.Parallel()

	start := time.Unix(1_000, 0)
	source := newMetaSource()
	lookup := "  - name: " + metaLookup + "\n    connection: audiences\n    mode: lookup\n"
	view := metaView(t, source, lookup+snapDef(""))

	lookups := []segment.Lookup{{Segment: metaLookup, ID: memberAlice}}
	require.NoError(t, view.Contains(t.Context(), lookups))
	require.Equal(t, segment.Member, lookups[0].State)

	before := view.LookupStatus()[metaLookup]
	require.Equal(t, 1, before.Entries)

	source.write(metaLookup, 1, memberAlice)
	source.write(metaSnap, 1, memberAlice)
	require.NoError(t, view.RefreshVersions(t.Context(), start))

	source.write(metaLookup, 2, memberBob)
	require.NoError(t, view.RefreshVersions(t.Context(), start.Add(5*time.Second)))

	after := view.LookupStatus()[metaLookup]
	assert.Equal(t, before.Entries, after.Entries, "the cache stays")
	assert.Equal(t, before.Version, after.Version, "the version of the lookup segment is not the metadata")
	assert.NotContains(t, view.SnapshotStatus(), metaLookup)

	only := newMetaSource()
	lookupOnly := metaView(t, only, lookup)

	require.NoError(t, lookupOnly.RefreshVersions(t.Context(), start))
	assert.Zero(t, only.refreshCount(), "no snapshot segment follows the metadata: nothing is read")
}
