package segmentruntime_test

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
)

// countingBinder is a store that counts the reads of the version of each segment, over all its bindings.
type countingBinder struct {
	heldBinder

	reads *versionReads
	// keepsState marks a store whose provider acts on the version it reads.
	keepsState bool
}

type versionReads struct {
	count map[string]int
	mu    sync.Mutex
}

type countingStore struct {
	heldStore

	reads *versionReads
}

func (b countingBinder) Bind(name string, defs []segmentruntime.BoundDefinition) (*segmentruntime.Binding, error) {
	binding, err := b.heldBinder.Bind(name, defs)
	if err != nil {
		return nil, fmt.Errorf("bind: %w", err)
	}

	store, ok := binding.Provider.(heldStore)
	if !ok {
		return nil, errStoreDown
	}

	counting := countingStore{heldStore: store, reads: b.reads}
	binding.Versioner, binding.Source = counting, counting
	binding.VersionerKeepsState = b.keepsState

	return binding, nil
}

func (s countingStore) Version(ctx context.Context, name string) (string, error) {
	s.reads.mu.Lock()
	s.reads.count[name]++
	s.reads.mu.Unlock()

	token, err := s.heldStore.Version(ctx, name)
	if err != nil {
		return "", fmt.Errorf("counted: %w", err)
	}

	return token, nil
}

func (r *versionReads) of(name string) int {
	r.mu.Lock()
	defer r.mu.Unlock()

	return r.count[name]
}

// A flag set that keeps its flags and one that follows the file each poll a binding of the file: a version key that
// both declare the same way is read once per interval.
func TestRunSegmentVersions_frozenBesideValidReadsOnce(t *testing.T) {
	t.Parallel()

	const (
		audience = "  - name: audience\n    connection: audiences\n    version: {key: v}\n"
		lookup   = segHeader + audience + "    mode: lookup\n"
		snap     = segHeader + audience
		static   = "  - name: other\n    members: [zed]\n"
		added    = "  - name: beta\n    connection: audiences\n    mode: lookup\n"
	)

	tests := []struct {
		name      string
		before    string
		after     string
		intervals int
		wantReads int
		keeps     bool
	}{
		{
			name: "lookup: each declares its own key", before: lookup,
			after: strings.Replace(lookup, "{key: v}", "{key: w}", 1), intervals: 4, wantReads: 8,
		},
		{name: "lookup: the resolver is shared", before: lookup, after: lookup + static, intervals: 4, wantReads: 4},
		{name: "lookup: there are two resolvers", before: lookup, after: lookup + added, intervals: 4, wantReads: 4},
		{name: "snapshot: the held set is shared", before: snap, after: snap + static, intervals: 4, wantReads: 4},
		{
			name: "lookup: two resolvers of a store that acts on what it reads", before: lookup, after: lookup + added,
			intervals: 4, wantReads: 8, keeps: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			source := segmenttest.NewMemorySource(map[string][]string{audienceSegmentName: {memberAlice}})
			reads := &versionReads{count: map[string]int{}}
			holder := flagruntime.NewHolder()
			eng := flagruntime.NewEngine(
				nil, newService(t), holder,
				flagruntime.WithSegmentStores(
					segmentruntime.StoreTable{connAudiences: {Kind: kindRedis, Capabilities: bothStore()}},
				),
				flagruntime.WithSegments(patient(&segmentruntime.Env{
					Binder: countingBinder{heldBinder: heldBinder{source: source}, reads: reads, keepsState: tt.keeps},
				})),
			)

			ctx, cancel := context.WithCancel(t.Context())
			engineDone, done := make(chan struct{}), make(chan struct{})

			go func() {
				defer close(engineDone)

				eng.Run(ctx)
			}()

			valid := flagspec.FlagSet{
				Name: "a", Sources: src("f1"), SegmentSources: src(segObject), APIKeys: []string{keyA},
			}
			invalid := flagspec.FlagSet{Name: "a", SegmentSources: src(segObject), APIKeys: []string{keyA}}
			other := valid
			other.Name, other.APIKeys = "c", []string{keyB}
			submit := func(gen uint64, file string, set flagspec.FlagSet) {
				eng.Submit(revision(content(gen, objs{
					"f1": obj(flagruntime.KindFlags, []byte(viewFlagsYAML)), segObject: segObj(file),
					setsName: setsObj(t, set, other),
				}), gen))

				_, err := eng.Await(ctx, gen)
				require.NoError(t, err)

				for _, name := range []string{"a", "c"} {
					require.NoError(t, holder.Load().FlagSets[name].Segments.View.Contains(ctx,
						[]segment.Lookup{{Segment: audienceSegmentName, ID: memberAlice}}))
				}
			}

			submit(1, tt.before, valid)

			tick := newTicker()

			go func() {
				defer close(done)

				segmentruntime.RunVersions(ctx, viewsOf(holder), &segmentruntime.Poll{
					Wait: tick.wait, OnPass: tick.onPass, OnIdle: tick.onIdle, Tick: time.Second,
				})
			}()

			defer func() {
				cancel()
				<-done
				<-engineDone
			}()

			interval := int(segmentruntime.DefaultVersionInterval / time.Second)

			// one tick at a time: the loop starts no pass for a connection whose pass still runs
			step := func(ticks int) {
				for range ticks {
					tick.joined(t, 1)
				}
			}

			// the old binding is polled alone first, so that the new one starts out of step with it
			step(3)
			submit(2, tt.after, invalid)
			step(2 * interval)

			from := reads.of(audienceSegmentName)

			step(tt.intervals * interval)

			assert.Equal(t, tt.wantReads, reads.of(audienceSegmentName)-from)
		})
	}
}

// A snapshot segment that follows the metadata of its writer is seen within one interval beside a flag set that keeps
// its flags, whichever of the two is polled first: each reads the metadata before it refreshes the held set.
func TestRunSegmentVersions_frozenBesideValidFollowsMeta(t *testing.T) {
	t.Parallel()

	const (
		snapshot = "  - name: audience\n    connection: audiences\n    mode: snapshot\n"
		static   = "  - name: other\n    members: [zed]\n"
	)

	tests := []struct {
		name         string
		frozen, live string // the names give the order in which the two are polled
		wantPulls    int    // pulls in the interval that sees the change
		// unversioned is a set with no metadata item: nothing tells a change, so every refresh pulls it whole
		unversioned bool
		// readFails fails one read of the metadata, of the provider of the frozen flag set, in the pass that sees the
		// change
		readFails bool
		// dropped makes the flag set that follows the file stop listing the segments object before the change
		dropped bool
		want    bool
	}{
		{name: "the frozen flag set sorts first", frozen: "a", live: "c", wantPulls: 1, want: true},
		{name: "the frozen flag set sorts last", frozen: "c", live: "a", wantPulls: 1, want: true},
		{
			name:   "without metadata the frozen flag set sorts first",
			frozen: "a", live: "c", unversioned: true, wantPulls: 1, want: true,
		},
		{
			name:   "without metadata the frozen flag set sorts last",
			frozen: "c", live: "a", unversioned: true, wantPulls: 1, want: true,
		},
		{
			name:   "without metadata one failed read does not delay the set",
			frozen: "a", live: "c", unversioned: true, readFails: true, wantPulls: 1, want: true,
		},
		{
			name:   "a failed read of the flag set polled second keeps the set the first one read",
			frozen: "c", live: "a", readFails: true, wantPulls: 1, want: true,
		},
		{
			name:   "the other flag set stops listing the segments object, the frozen one sorts first",
			frozen: "a", live: "c", dropped: true, wantPulls: 1, want: true,
		},
		{
			name:   "the other flag set stops listing the segments object, the frozen one sorts last",
			frozen: "c", live: "a", dropped: true, wantPulls: 1, want: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			source := newMetaSource()
			write := func(version int, ids ...string) {
				if tt.unversioned {
					source.Set(audienceSegmentName, ids)

					return
				}

				source.write(audienceSegmentName, int64(version), ids...)
			}
			write(1, memberAlice)

			capabilities := bothStore()
			capabilities.Meta = source

			binder := &metaBinder{source: source, forks: true}
			holder := flagruntime.NewHolder()
			eng := flagruntime.NewEngine(
				nil, newService(t), holder,
				flagruntime.WithSegmentStores(
					segmentruntime.StoreTable{connAudiences: {Kind: kindRedis, Capabilities: capabilities}},
				),
				flagruntime.WithSegments(patient(&segmentruntime.Env{
					Binder: binder,
				})),
			)

			ctx, cancel := context.WithCancel(t.Context())
			engineDone, done := make(chan struct{}), make(chan struct{})

			go func() {
				defer close(engineDone)

				eng.Run(ctx)
			}()

			valid := flagspec.FlagSet{
				Name: tt.live, Sources: src("f1"), SegmentSources: src(segObject), APIKeys: []string{keyA},
			}
			follower := valid
			follower.Name, follower.APIKeys = tt.frozen, []string{keyB}
			broken := flagspec.FlagSet{Name: tt.frozen, SegmentSources: src(segObject), APIKeys: []string{keyB}}
			submit := func(gen uint64, file string, set flagspec.FlagSet) {
				eng.Submit(revision(content(gen, objs{
					"f1": obj(flagruntime.KindFlags, []byte(viewFlagsYAML)), segObject: segObj(file),
					setsName: setsObj(t, valid, set),
				}), gen))

				_, err := eng.Await(ctx, gen)
				require.NoError(t, err)
			}

			submit(1, segHeader+snapshot, follower)

			tick := newTicker()

			go func() {
				defer close(done)

				segmentruntime.RunVersions(ctx, viewsOf(holder), &segmentruntime.Poll{
					Wait: tick.wait, OnPass: tick.onPass, OnIdle: tick.onIdle, Tick: time.Second,
				})
			}()

			defer func() {
				cancel()
				<-done
				<-engineDone
			}()

			interval := int(segmentruntime.DefaultVersionInterval / time.Second)
			step := func(ticks int) {
				for range ticks {
					tick.joined(t, 1)
				}
			}
			asked := tt.live
			held := func() bool {
				members, ok := holder.Load().FlagSets[asked].Segments.View.SnapshotMembers(audienceSegmentName)
				require.True(t, ok)
				require.NotNil(t, members.Set)

				return members.Set.Contains(memberBob)
			}

			step(2 * interval)
			submit(2, segHeader+snapshot+static, broken)
			step(2 * interval)
			require.False(t, held())

			if tt.dropped {
				valid.SegmentSources = nil

				submit(3, segHeader+snapshot+static, broken)
				step(2 * interval)

				asked = tt.frozen
			}

			if tt.readFails {
				binder.failOlderReads()
			}

			write(2, memberAlice, memberBob)

			from := source.Calls(segmenttest.OpMembers)

			step(interval)

			assert.Equal(t, tt.wantPulls, source.Calls(segmenttest.OpMembers)-from)
			assert.Equal(t, tt.want, held())

			_, storeErrors := holder.Load().FlagSets[asked].Segments.View.Health()
			assert.Zero(t, storeErrors)

			status := holder.Load().FlagSets[asked].Segments.View.SnapshotStatus()[audienceSegmentName]

			// without metadata nothing tells a change: there is no version source to report
			wantStatus := segmentruntime.SnapshotStatus{}
			if !tt.unversioned {
				wantStatus = segmentruntime.SnapshotStatus{
					VersionSource: segmentruntime.VersionFromSDK, SDK: segmentruntime.SDKMetaStatus{Version: 2},
				}
			}

			assert.Equal(t, wantStatus.VersionSource, status.VersionSource)
			assert.Equal(t, wantStatus.SDK.Version, status.SDK.Version)
		})
	}
}
