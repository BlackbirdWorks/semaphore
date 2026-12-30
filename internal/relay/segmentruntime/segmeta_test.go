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
	metaKeyLine = "    version: {key: ver}\n"
	modeSnap    = "snapshot"
	metaSnap    = "meta-snap"
	metaLookup  = "meta-lookup"
	metaKeyed   = "meta-keyed"
)

var errMetaBad = errors.New("the segment metadata is malformed")

// metaSource is a store that follows the metadata of the segment writer: the version of a segment is the version of
// its metadata, and the error ErrNoVersion while it has none, as the Valkey provider answers.
type metaSource struct {
	*segmenttest.MemorySource

	stored     map[string]segment.SDKMeta
	seen       map[string]segment.SDKMeta
	keyed      map[string]string
	refreshErr error
	outage     bool
	// failRead fails the next read of the metadata; readFailed holds that result until the read after it.
	failRead   bool
	readFailed bool
	mu         sync.Mutex
	refreshes  int
}

type metaBinder struct {
	source *metaSource
	bound  []segmentruntime.BoundDefinition
	// forked holds the providers of the bindings, in the order in which they were bound.
	forked []*metaSource
	mu     sync.Mutex
	// forks gives each binding a provider of its own, as the Valkey connection does.
	forks bool
	// sized lets the store count and list a segment, so that a small set of the set layout is held whole.
	sized bool
	// bareAfterFirst gives the bindings after the first one no source of members (a store that cannot list them).
	bareAfterFirst bool
	// uncached marks a store with a cache of its own: it asks for the metadata of the segments with no relay cache.
	uncached bool
	binds    int
}

func newMetaSource() *metaSource {
	return &metaSource{
		MemorySource: segmenttest.NewMemorySource(map[string][]string{
			metaSnap: {memberAlice}, metaLookup: {memberAlice}, metaKeyed: {memberAlice},
		}),
		stored: map[string]segment.SDKMeta{}, seen: map[string]segment.SDKMeta{}, keyed: map[string]string{},
	}
}

func (m *metaSource) RefreshMeta(context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.refreshes++
	m.readFailed, m.failRead = m.failRead, false

	if m.readFailed {
		return fmt.Errorf("metadata: %w", errStoreDown)
	}

	if m.outage {
		return fmt.Errorf("metadata: %w", errStoreDown) // what was read before stays for the status
	}

	m.seen = maps.Clone(m.stored)

	return m.refreshErr
}

func (m *metaSource) MetaOf(name string) (segment.SDKMeta, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()

	meta, ok := m.seen[name]
	meta.Stale = ok && m.outage

	return meta, ok
}

// Version is the version key of a segment that declares one, and the metadata for the others; during an outage both
// fail, as the Valkey provider does (a failed GET, a failed metadata read).
func (m *metaSource) Version(_ context.Context, name string) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.outage || m.readFailed {
		return "", fmt.Errorf("version of %q: %w", name, errStoreDown)
	}

	if meta, ok := m.seen[name]; ok && meta.FormatUnsupported {
		return "", fmt.Errorf("meta source: %q: %w", name, segment.ErrUnsupportedFormat)
	}

	if token, ok := m.keyed[name]; ok {
		return "v:" + token, nil
	}

	meta, ok := m.seen[name]
	if !ok || !meta.HasVersion() {
		return "", fmt.Errorf("%w: %q", segment.ErrNoVersion, name)
	}

	return fmt.Sprintf("m:%d", meta.Version), nil
}

// writeKeyed is the writer of a segment that declares a version key: the members and the key change.
func (m *metaSource) writeKeyed(token string, ids ...string) {
	const name = metaKeyed

	m.Set(name, ids)

	m.mu.Lock()
	defer m.mu.Unlock()

	m.keyed[name] = token
}

func (m *metaSource) setOutage(on bool) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.outage = on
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

func (m *metaSource) setMeta(name string, meta *segment.SDKMeta) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.stored[name] = *meta
}

func (m *metaSource) dropMeta(name string) {
	m.mu.Lock()
	defer m.mu.Unlock()

	delete(m.stored, name)
}

// failNextRead makes the next read of the metadata of this provider fail, once.
func (m *metaSource) failNextRead() {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.failRead = true
}

func (m *metaSource) refreshCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()

	return m.refreshes
}

// fork is another provider on the same store: it has the same members and metadata, and its own read of the metadata.
func (m *metaSource) fork() *metaSource {
	m.mu.Lock()
	defer m.mu.Unlock()

	return &metaSource{
		MemorySource: m.MemorySource, stored: m.stored, seen: map[string]segment.SDKMeta{}, keyed: m.keyed,
	}
}

func (b *metaBinder) Bind(
	_ string, defs []segmentruntime.BoundDefinition,
) (*segmentruntime.Binding, error) {
	b.mu.Lock()
	b.bound = append(b.bound, defs...)
	b.mu.Unlock()

	source := b.source
	if b.forks {
		source = b.source.fork()
	}

	b.mu.Lock()
	b.binds++
	b.forked = append(b.forked, source)
	bare := b.bareAfterFirst && b.binds > 1
	b.mu.Unlock()

	if bare {
		return &segmentruntime.Binding{Provider: source, Versioner: source}, nil
	}

	binding := &segmentruntime.Binding{
		Provider: source, Versioner: source, Source: source, Meta: source, MetaForUncached: b.uncached,
	}
	if b.sized {
		binding.Sizer = source
	}

	return binding, nil
}

// newest is the provider of the binding that was bound last.
// failOlderReads makes the next read of the metadata fail for the provider of every binding but the newest.
func (b *metaBinder) failOlderReads() {
	b.mu.Lock()
	defer b.mu.Unlock()

	for _, older := range b.forked[:len(b.forked)-1] {
		older.failNextRead()
	}
}

func snapDef(extra string) string {
	return "  - name: " + metaSnap + "\n    connection: audiences\n    mode: snapshot\n" + extra
}

func metaView(t *testing.T, source *metaSource, doc string) *segmentruntime.View {
	t.Helper()

	return metaViewBound(t, &metaBinder{source: source}, doc)
}

func metaViewBound(t *testing.T, binder *metaBinder, doc string) *segmentruntime.View {
	t.Helper()

	builder := viewBuilderWith(t, lifeEnv(binder))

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
// the pending mark; a version that the definition declares wins and the metadata is not read for it. A version value
// is not a source for a snapshot segment (it is pulled at every refresh), so it says none.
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
				SDK: segmentruntime.SDKMetaStatus{
					Version: 4, UpdatedAt: updated.UTC(), Members: &members, Format: "1",
				},
			},
			wantRefresh: 1,
		},
		{
			name: "no count, a change that is not announced",
			meta: &segment.SDKMeta{Version: 5, UpdatedAt: updated, Pending: true},
			wantStatus: segmentruntime.SnapshotStatus{
				VersionSource: segmentruntime.VersionFromSDK,
				SDK: segmentruntime.SDKMetaStatus{
					Version: 5, UpdatedAt: updated.UTC(), Pending: true, Format: "1",
				},
			},
			wantRefresh: 1,
		},
		{name: "no metadata", wantStatus: segmentruntime.SnapshotStatus{}, wantRefresh: 1},
		{
			name: "a declared key wins", extra: metaKeyLine,
			meta: &segment.SDKMeta{Version: 4, UpdatedAt: updated},
			wantStatus: segmentruntime.SnapshotStatus{
				VersionSource: segmentruntime.VersionFromKey,
				SDK:           segmentruntime.SDKMetaStatus{Version: 4, UpdatedAt: updated.UTC(), Format: "1"},
			},
			wantRefresh: 1,
		},
		{
			name: "a declared value wins", extra: "    version: {value: v1}\n",
			meta: &segment.SDKMeta{Version: 4, UpdatedAt: updated},
			wantStatus: segmentruntime.SnapshotStatus{
				SDK: segmentruntime.SDKMetaStatus{Version: 4, UpdatedAt: updated.UTC(), Format: "1"},
			},
			wantRefresh: 1,
		},
		{
			name: "written for the first time: only the pending mark, pulled at every refresh",
			meta: &segment.SDKMeta{Pending: true},
			wantStatus: segmentruntime.SnapshotStatus{
				SDK: segmentruntime.SDKMetaStatus{Pending: true, Format: "1"},
			},
			wantRefresh: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			source := newMetaSource()
			if tt.meta != nil {
				source.setMeta(metaSnap, tt.meta)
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

// A lookup segment with a cache that declares no version follows the metadata like a snapshot segment does: a new
// token drops its cached answers (the negative ones too), once for each change that a read sees, and no other segment
// is touched. No metadata, a failed read and a declared version key drop nothing.
func TestView_LookupSegmentsFollowTheMetadata(t *testing.T) {
	t.Parallel()

	const other = "meta-other"

	start := time.Unix(1_000, 0)
	source := newMetaSource()
	source.Set(other, []string{memberAlice})
	source.writeKeyed("k1", memberAlice)

	lookup := func(name, extra string) string {
		return "  - name: " + name + "\n    connection: audiences\n    mode: lookup\n" + extra
	}
	view := metaView(t, source, lookup(metaLookup, "")+lookup(other, "")+lookup(metaKeyed, metaKeyLine))

	ask := func(name, id string) segment.State {
		lookups := []segment.Lookup{{Segment: name, ID: id}}
		require.NoError(t, view.Contains(t.Context(), lookups))

		return lookups[0].State
	}

	steps := []struct {
		act       func()
		name      string
		segment   string
		id        string
		wantCalls int
		want      segment.State
		wantErr   bool
	}{
		{name: "a first answer is asked of the store", act: func() {}, segment: metaLookup, id: memberBob,
			want: segment.NotMember, wantCalls: 1},
		{name: "another segment", act: func() {}, segment: other, id: memberAlice, want: segment.Member, wantCalls: 2},
		{
			name:      "the keyed one",
			act:       func() {},
			segment:   metaKeyed,
			id:        memberBob,
			want:      segment.NotMember,
			wantCalls: 3,
		},
		{name: "no metadata item: nothing is dropped", act: func() {}, segment: metaLookup, id: memberBob,
			want: segment.NotMember, wantCalls: 3},
		{
			name: "the writer adds a member and raises the version: one call, a member",
			act:  func() { source.write(metaLookup, 1, memberAlice, memberBob) }, segment: metaLookup, id: memberBob,
			want: segment.Member, wantCalls: 4,
		},
		{name: "the other segment keeps its cache", act: func() {}, segment: other, id: memberAlice,
			want: segment.Member, wantCalls: 4},
		{
			name:      "a removal raises it: the positive entry is dropped",
			act:       func() { source.write(metaLookup, 2, memberAlice) },
			segment:   metaLookup,
			id:        memberBob,
			want:      segment.NotMember,
			wantCalls: 5,
		},
		{
			name: "a failed read of the metadata drops nothing", act: func() {
				source.write(metaLookup, 3, memberAlice, memberBob)
				source.setOutage(true)
			},
			segment: metaLookup, id: memberBob, want: segment.NotMember, wantCalls: 5, wantErr: true,
		},
		{
			name:      "back: the change is seen",
			act:       func() { source.setOutage(false) },
			segment:   metaLookup,
			id:        memberBob,
			want:      segment.Member,
			wantCalls: 6,
		},
		{
			name:      "a declared key wins: the metadata is ignored",
			act:       func() { source.setMeta(metaKeyed, &segment.SDKMeta{Version: 9, UpdatedAt: start}) },
			segment:   metaKeyed,
			id:        memberBob,
			want:      segment.NotMember,
			wantCalls: 6,
		},
		{name: "the same version: no drop", act: func() {}, segment: metaLookup, id: memberBob, want: segment.Member,
			wantCalls: 6},
	}

	for i, step := range steps {
		step.act()

		err := view.RefreshVersions(t.Context(), start.Add(time.Duration(i)*5*time.Second))
		if step.wantErr {
			require.Error(t, err, step.name)
		} else {
			require.NoError(t, err, step.name)
		}

		assert.Equal(t, step.want, ask(step.segment, step.id), step.name)
		assert.Equal(t, step.wantCalls, source.Calls(segmenttest.OpContains), step.name+": store calls")
	}

	assert.Equal(
		t,
		map[string]segmentruntime.VersionSource{
			metaLookup: segmentruntime.VersionFromSDK, other: segmentruntime.VersionFromSDK,
			metaKeyed: segmentruntime.VersionFromKey,
		},
		view.LookupVersionSources(),
	)
}

// A held set follows the metadata too: a new token drops it, it is read again when the next poll finds it due, and the
// lookups are answered from the new set without a call to the store.
func TestView_HeldSetIsReadAgainAfterAMetadataChange(t *testing.T) {
	t.Parallel()

	start := time.Unix(1_000, 0)
	source := newMetaSource()
	source.write(metaLookup, 1, memberAlice)

	doc := "  - name: " + metaLookup + "\n    connection: audiences\n    mode: lookup\n"
	view := metaViewBound(t, &metaBinder{source: source, sized: true}, doc)

	require.NoError(t, view.RefreshVersions(t.Context(), start))
	assert.True(t, view.LookupStatus()[metaLookup].Held, "held at the first poll")
	assert.Equal(t, 1, source.Calls(segmenttest.OpMembers))

	source.write(metaLookup, 2, memberAlice, memberBob)
	require.NoError(t, view.RefreshVersions(t.Context(), start.Add(5*time.Second)))

	assert.Equal(t, 2, source.Calls(segmenttest.OpMembers), "dropped by the new token and read again")

	lookups := []segment.Lookup{{Segment: metaLookup, ID: memberBob}}
	require.NoError(t, view.Contains(t.Context(), lookups))
	assert.Equal(t, segment.Member, lookups[0].State)
	assert.Zero(t, source.Calls(segmenttest.OpContains), "answered from the held set")
}

// A connection with lookup segments that have no cache still reads metadata in the background for format and hint
// checks, without following it as a version source.
func TestView_LookupWithoutCacheReadsNoMetadata(t *testing.T) {
	t.Parallel()

	source := newMetaSource()
	lookup := "  - name: " + metaLookup + "\n    connection: audiences\n    mode: lookup\n    lru: {enabled: false}\n"
	view := metaView(t, source, lookup)

	require.NoError(t, view.RefreshVersions(t.Context(), time.Unix(1_000, 0)))
	assert.Equal(t, 1, source.refreshCount(), "metadata is read in the background for format checks")
	assert.Empty(t, view.LookupVersionSources()[metaLookup], "no cache entry to drop: not used as a version source")
}

// A store with a cache of its own (DAX) asks for the metadata of the lookup segments with no cache of the relay too:
// its changes open the window in which that cache is bypassed. Metadata is still read in the background for every
// segment for format checks, while MetaVersion and NoVersion reflect version-following intent.
func TestView_LookupWithoutCacheFollowsTheMetadataOfAStoreCache(t *testing.T) {
	t.Parallel()

	lookup := "  - name: " + metaLookup + "\n    connection: audiences\n    mode: lookup\n    lru: {enabled: false}\n"
	pinned := lookup + "    version: {value: v1}\n"
	keyed := lookup + "    version: {key: ver}\n"

	tests := []struct {
		name              string
		doc               string
		wantVersionSource segmentruntime.VersionSource
		uncached          bool
		wantNoVersion     bool
	}{
		{
			name:              "a store with a cache follows the metadata",
			doc:               lookup,
			uncached:          true,
			wantVersionSource: segmentruntime.VersionFromSDK,
			wantNoVersion:     true,
		},
		{
			name:          "a store without one does not follow it for versions",
			doc:           lookup,
			uncached:      false,
			wantNoVersion: true,
		},
		{
			name:          "a declared value is not followed",
			doc:           pinned,
			uncached:      true,
			wantNoVersion: false,
		},
		{
			name:              "a declared key is read, not the metadata",
			doc:               keyed,
			uncached:          true,
			wantVersionSource: segmentruntime.VersionFromKey,
			wantNoVersion:     false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			source := newMetaSource()
			binder := &metaBinder{source: source, uncached: tt.uncached}
			view := metaViewBound(t, binder, tt.doc)

			require.NoError(t, view.RefreshVersions(t.Context(), time.Unix(1_000, 0)))
			assert.Equal(t, 1, source.refreshCount(), "metadata is always read for format checks")
			assert.Equal(t, tt.wantVersionSource, view.LookupVersionSources()[metaLookup])

			binder.mu.Lock()
			defer binder.mu.Unlock()

			require.Len(t, binder.bound, 1)
			assert.Equal(t, tt.wantNoVersion, binder.bound[0].NoVersion)
		})
	}
}

// During an outage of the store a segment that follows the metadata is told like one that declares a version key: its
// version is an error, the held set keeps answering and says STALE, the failure is reported once; when the store is
// back the set is pulled if the version moved meanwhile, and only then.
func TestView_AnOutageOfTheMetadataIsAnOutageOfTheVersion(t *testing.T) {
	t.Parallel()

	start := time.Unix(1_000, 0)
	source := newMetaSource()
	keyed := "  - name: " + metaKeyed + "\n    connection: audiences\n    mode: snapshot\n    version: {key: ver}\n"

	builder := viewBuilderWith(t, lifeEnv(&metaBinder{source: source}))
	served := buildAndCommit(t, builder, viewContent(t, segHeader+snapDef("")+keyed)).Runtime.FlagSets["a"].Segments
	view := served.View

	type want struct {
		state  segment.State
		status segment.Status
	}

	steps := []struct {
		act         func()
		name        string
		wantHealthy int
		wantFailing int
		wantPulls   int
		want        want
		wantErr     bool
		wantStale   bool
	}{
		{
			name: "loaded", wantPulls: 2, wantHealthy: 2,
			act:  func() { source.write(metaSnap, 1, memberAlice); source.writeKeyed("1", memberAlice) },
			want: want{state: segment.Member, status: segment.StatusHealthy},
		},
		{
			name: "the store fails: reported, stale, the set is kept", wantPulls: 2, wantFailing: 2, wantErr: true,
			wantStale: true,
			act:       func() { source.setOutage(true) },
			want:      want{state: segment.Member, status: segment.StatusStale},
		},
		{
			name: "still down: stale, not reported again", wantPulls: 2, wantFailing: 2, wantStale: true,
			act:  func() {},
			want: want{state: segment.Member, status: segment.StatusStale},
		},
		{
			name: "back, the writer changed the set meanwhile: pulled", wantPulls: 4, wantHealthy: 2,
			act: func() {
				source.write(metaSnap, 2, memberBob)
				source.writeKeyed("2", memberBob)
				source.setOutage(false)
			},
			want: want{state: segment.NotMember, status: segment.StatusHealthy},
		},
		{
			name: "down again", wantPulls: 4, wantFailing: 2, wantErr: true, wantStale: true,
			act:  func() { source.setOutage(true) },
			want: want{state: segment.NotMember, status: segment.StatusStale},
		},
		{
			name: "back, nothing changed: healthy, not pulled", wantPulls: 4, wantHealthy: 2,
			act:  func() { source.setOutage(false) },
			want: want{state: segment.NotMember, status: segment.StatusHealthy},
		},
	}

	for i, step := range steps {
		step.act()

		err := view.RefreshVersions(t.Context(), start.Add(time.Duration(i)*5*time.Second))
		if step.wantErr {
			require.ErrorIs(t, err, errStoreDown, step.name)
		} else {
			require.NoError(t, err, step.name)
		}

		for _, name := range []string{metaSnap, metaKeyed} {
			state, status, ok := served.Catalog.Answer(name, memberAlice)
			assert.True(t, ok, step.name+": "+name)
			assert.Equal(t, step.want, want{state: state, status: status}, step.name+": "+name)
		}

		healthy, failing := view.Health()
		assert.Equal(t, step.wantHealthy, healthy, step.name+": healthy")
		assert.Equal(t, step.wantFailing, failing, step.name+": failing")
		assert.Equal(t, step.wantPulls, source.Calls(segmenttest.OpMembers), step.name+": pulls")
		assert.Equal(
			t,
			step.wantStale,
			view.SnapshotStatus()[metaSnap].SDK.Stale,
			step.name+": status marks the last good read",
		)
	}
}

// Only a segment that declares no version is bound to follow the metadata: a segment with a version key or a version
// value is not, so the store reads no metadata for it.
func TestView_OnlyASegmentWithoutVersionIsBoundToFollowTheMetadata(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		extra string
		mode  string
		want  bool
	}{
		{name: "snapshot, no version", mode: modeSnap, want: true},
		{name: "snapshot, version key", mode: modeSnap, extra: metaKeyLine},
		{name: "snapshot, version value", mode: modeSnap, extra: "    version: {value: v1}\n"},
		{name: "lookup, no version", mode: "lookup", want: true},
		{name: "lookup, version key", mode: "lookup", extra: metaKeyLine},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			binder := &metaBinder{source: newMetaSource()}
			doc := "  - name: " + metaSnap + "\n    connection: audiences\n    mode: " + tt.mode + "\n" + tt.extra
			_ = metaViewBound(t, binder, doc)

			require.Len(t, binder.bound, 1)
			assert.Equal(t, tt.want, binder.bound[0].MetaVersion)
		})
	}
}

// A hand edit of a segment that the SDK wrote is not pulled until the metadata version moves, which is what the
// documented repair does: a bump after the hand edit makes the relay pull the edited members.
func TestView_AHandEditIsPulledAfterABump(t *testing.T) {
	t.Parallel()

	start := time.Unix(1_000, 0)
	source := newMetaSource()
	builder := viewBuilderWith(t, lifeEnv(&metaBinder{source: source}))
	served := buildAndCommit(t, builder, viewContent(t, segHeader+snapDef(""))).Runtime.FlagSets["a"].Segments
	view := served.View

	steps := []struct {
		act       func()
		name      string
		wantPulls int
		wantAlice segment.State
	}{
		{
			name: "written by the SDK", act: func() { source.write(metaSnap, 1, memberAlice) },
			wantPulls: 1, wantAlice: segment.Member,
		},
		{
			name: "an operator removes a member by hand: not seen", act: func() { source.Set(metaSnap, nil) },
			wantPulls: 1, wantAlice: segment.Member,
		},
		{
			name: "a bump: the hand edit is pulled", act: func() {
				source.setMeta(metaSnap, &segment.SDKMeta{
					Version: 2, UpdatedAt: time.Date(2026, 12, 1, 11, 0, 0, 0, time.UTC),
				})
			},
			wantPulls: 2, wantAlice: segment.NotMember,
		},
	}

	for i, step := range steps {
		step.act()

		require.NoError(t, view.RefreshVersions(t.Context(), start.Add(time.Duration(i)*5*time.Second)), step.name)
		assert.Equal(t, step.wantPulls, source.Calls(segmenttest.OpMembers), step.name+": pulls")

		state, _, ok := served.Catalog.Answer(metaSnap, memberAlice)
		assert.True(t, ok, step.name)
		assert.Equal(t, step.wantAlice, state, step.name)
	}
}

// A view that does not exist reports no snapshot segment.
func TestView_SnapshotStatusOfNoView(t *testing.T) {
	t.Parallel()

	var view *segmentruntime.View

	assert.Nil(t, view.SnapshotStatus())
}

// A reload that changes another segment of the object hands the unchanged snapshot to the new binding, whose provider
// reads the metadata from then on: the carried holder follows that provider, so a change of the writer after the reload
// is pulled (it is never read from the provider of the retired binding, whose metadata nobody refreshes).
func TestView_ACarriedSnapshotFollowsTheMetadataOfTheNewBinding(t *testing.T) {
	t.Parallel()

	start := time.Unix(1_000, 0)
	source := newMetaSource()
	builder := viewBuilderWith(t, lifeEnv(&metaBinder{source: source, forks: true}))

	keyed := func(key string) string {
		return "  - name: " + metaKeyed + "\n    connection: audiences\n    mode: snapshot\n    version: {key: " + key + "}\n"
	}

	first := buildAndCommit(t, builder, viewContent(t, segHeader+snapDef("")+keyed("ver"))).
		Runtime.FlagSets["a"].Segments.View

	source.write(metaSnap, 1, memberAlice)
	source.writeKeyed("1", memberAlice)
	require.NoError(t, first.RefreshVersions(t.Context(), start))
	require.Equal(t, 2, source.Calls(segmenttest.OpMembers), "both pulled once")

	second := buildAndCommit(t, builder, revision(viewContent(t, segHeader+snapDef("")+keyed("other")), 2)).
		Runtime.FlagSets["a"].Segments.View

	steps := []struct {
		act       func()
		name      string
		wantPulls int
	}{
		{name: "after the reload: the new key is pulled, the carried set is not", act: func() {}, wantPulls: 3},
		{name: "nothing changed", act: func() {}, wantPulls: 3},
		{
			name: "the writer changed the carried segment", act: func() { source.write(metaSnap, 2, memberBob) },
			wantPulls: 4,
		},
		{name: "and then quiet", act: func() {}, wantPulls: 4},
	}

	for i, step := range steps {
		step.act()

		require.NoError(t, second.RefreshVersions(t.Context(), start.Add(time.Duration(i+1)*5*time.Second)), step.name)
		assert.Equal(t, step.wantPulls, source.Calls(segmenttest.OpMembers), step.name)
	}

	assert.Equal(t, int64(2), second.SnapshotStatus()[metaSnap].SDK.Version, "the status is the new provider's")
}

// The metadata is read once for each pass of the binding, however many segments follow it, and the binding wakes at the
// shortest interval of its snapshot segments: alone the metadata is read every 5s (the default), and beside a keyed
// snapshot with a 1s interval it is read every second.
func TestView_TheMetadataReadFollowsTheIntervalOfTheBinding(t *testing.T) {
	t.Parallel()

	second := func(name string) string {
		return "  - name: " + name + "\n    connection: audiences\n    mode: snapshot\n"
	}

	tests := []struct {
		name      string
		doc       string
		wantReads int // metadata reads in 6 seconds, one pass offered each second
	}{
		{name: "alone: the default interval", doc: snapDef(""), wantReads: 2},
		{
			name:      "two segments that follow it: still one read for each pass",
			doc:       snapDef("") + second(metaLookup),
			wantReads: 2,
		},
		{
			name: "beside a keyed snapshot of 1s: its interval",
			doc: snapDef("") + second(metaKeyed) +
				"    version: {key: ver, interval: 1s}\n",
			wantReads: 6,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			start := time.Unix(1_000, 0)
			source := newMetaSource()
			view := metaView(t, source, tt.doc)

			for i := range 6 {
				require.NoError(t, view.RefreshVersions(t.Context(), start.Add(time.Duration(i)*time.Second)))
			}

			assert.Equal(t, tt.wantReads, source.refreshCount())
		})
	}
}

// A reload whose binding has no source of members keeps the carried snapshot as it is: it still answers from the set it
// holds, and the switch of its source is left out.
func TestView_ACarriedSnapshotSurvivesABindingWithoutASource(t *testing.T) {
	t.Parallel()

	start := time.Unix(1_000, 0)
	source := newMetaSource()
	builder := viewBuilderWith(t, lifeEnv(&metaBinder{source: source, bareAfterFirst: true}))

	first := buildAndCommit(t, builder, viewContent(t, segHeader+snapDef(""))).Runtime.FlagSets["a"].Segments.View

	source.write(metaSnap, 1, memberAlice)
	require.NoError(t, first.RefreshVersions(t.Context(), start))

	second := buildAndCommit(t, builder, revision(viewContent(t, segHeader+snapDef("")+
		"  - name: "+metaLookup+"\n    connection: audiences\n    mode: snapshot\n    version: {key: ver}\n"), 2)).
		Runtime.FlagSets["a"].Segments.View

	require.NoError(t, second.RefreshVersions(t.Context(), start.Add(5*time.Second)))
	assert.Equal(t, 1, source.Calls(segmenttest.OpMembers), "the carried set is held and its source is the one it had")
}

// A generation that is built but never committed (it failed a check after its segment sources were built, or a newer
// one replaced it) leaves the carried snapshot on the provider of the running generation: the holder is switched only
// by the commit. The running view keeps pulling a change of the writer through its own provider, and the commit that
// does come later moves the holder to the new provider.
func TestView_AnUncommittedGenerationLeavesTheCarriedSnapshotOnTheOldProvider(t *testing.T) {
	t.Parallel()

	start := time.Unix(1_000, 0)
	source := newMetaSource()
	builder := viewBuilderWith(t, lifeEnv(&metaBinder{source: source, forks: true}))

	keyed := func(key string) string {
		return "  - name: " + metaKeyed + "\n    connection: audiences\n    mode: snapshot\n    version: {key: " + key + "}\n"
	}

	running := buildAndCommit(t, builder, viewContent(t, segHeader+snapDef("")+keyed("ver"))).
		Runtime.FlagSets["a"].Segments.View

	source.write(metaSnap, 1, memberAlice)
	source.writeKeyed("1", memberAlice)
	require.NoError(t, running.RefreshVersions(t.Context(), start))
	require.Equal(t, 2, source.Calls(segmenttest.OpMembers), "both pulled once")

	// the next generation is built and its segment sources are bound (its first pass), but it is never committed
	candidate, err := builder.Build(t.Context(), revision(viewContent(t, segHeader+snapDef("")+keyed("other")), 2))
	require.NoError(t, err)

	next := candidate.Runtime.FlagSets["a"].Segments.View
	require.NoError(t, next.RefreshVersions(t.Context(), start.Add(time.Second)))
	require.Equal(t, 3, source.Calls(segmenttest.OpMembers), "the new key is pulled by the candidate")

	source.write(metaSnap, 2, memberBob)
	require.NoError(t, running.RefreshVersions(t.Context(), start.Add(10*time.Second)))

	assert.Equal(t, 4, source.Calls(segmenttest.OpMembers),
		"the running view pulls the change of the carried snapshot through its own provider")
	assert.Equal(t, int64(2), running.SnapshotStatus()[metaSnap].SDK.Version,
		"the status is the one of the provider that the running view polls")

	builder.Commit(candidate)

	source.write(metaSnap, 3, memberAlice)
	require.NoError(t, next.RefreshVersions(t.Context(), start.Add(20*time.Second)))
	assert.Equal(t, int64(3), next.SnapshotStatus()[metaSnap].SDK.Version,
		"after the commit the carried snapshot follows the provider of the new generation")
}
