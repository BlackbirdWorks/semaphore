package flagruntime_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
)

const (
	snapshotDoc    = segHeader + "  - name: audience\n    connection: audiences\n    mode: snapshot\n"
	snapshotFlag   = "audience-flag"
	snapshotMember = `(targetingKey in ["alice","bob"])`
)

// snapshotFlagsYAML is the flags of the tests below: one flag that uses the snapshot segment, one that uses it with a
// lookup twin, and a marker variation that changes with each reload.
func snapshotFlagsYAML(marker string) string {
	return fmt.Sprintf(`
audience-flag:
  variations: {on: %q, off: "off"}
  targeting:
    - {name: audience, query: 'targetingKey in segment("audience")', variation: on}
  defaultRule: {name: default, variation: off}
`, marker)
}

func snapshotContent(tb testing.TB, gen uint64, doc, marker string) *flagruntime.Content {
	tb.Helper()

	return content(gen, objs{
		"f1":      obj(flagruntime.KindFlags, []byte(snapshotFlagsYAML(marker))),
		segObject: segObj(doc),
		setsName: setsObj(tb, flagspec.FlagSet{
			Name: "a", Sources: src("f1"), SegmentSources: []string{segObject}, APIKeys: []string{keyA},
		}),
	})
}

// refresh pulls what the source holds into the holders of the view, at a time that is after the last one.
func refresh(t *testing.T, set *flagruntime.FlagSet, step int) {
	t.Helper()

	require.NoError(t, set.Segments.View.RefreshVersions(t.Context(), time.Unix(int64(step)*100, 0)))
}

// A flag that uses a snapshot segment is served with the members that the relay holds, written in its rules, as for a
// static segment; before the first pull it is refused (never an empty segment), and a store that fails after the first
// pull keeps serving the held members.
func TestFlagSet_InProcess_SnapshotSegment(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		doc        string
		wantQuery  string
		wantReason string
		members    []string
		// wantAwaited is the connection of each snapshot segment that a flag of the flag set still waits for
		wantAwaited []string
		maxIDs      int
		maxBytes    int
		maxIDBytes  int
		pull        bool
		failAfter   bool
	}{
		{
			name: "before the first pull", doc: snapshotDoc, members: []string{memberAlice, bobKey},
			wantReason: "not loaded yet", wantAwaited: []string{connAudiences},
		},
		{
			name: "loaded", doc: snapshotDoc, members: []string{bobKey, memberAlice}, pull: true,
			wantQuery: snapshotMember,
		},
		{name: "empty set", doc: snapshotDoc, pull: true, wantQuery: `(targetingKey pr and not (targetingKey pr))`},
		{
			name: "store down after the first pull", doc: snapshotDoc, members: []string{memberAlice, bobKey},
			pull: true, failAfter: true, wantQuery: snapshotMember,
		},
		{
			name: "above the bound", doc: snapshotDoc, members: []string{memberAlice, bobKey}, pull: true, maxIDs: 1,
			wantReason: "a segment has 2 ids, the bound is 1",
		},
		{
			name:       "above the bytes of one segment",
			doc:        snapshotDoc,
			members:    []string{memberAlice, bobKey},
			pull:       true,
			maxBytes:   7,
			wantReason: "a segment has 8 bytes of ids, the bound is 7",
		},
		{
			name: "a member longer than the relay looks up", doc: snapshotDoc, members: []string{memberAlice, bobKey},
			pull: true, maxIDBytes: 4,
			wantReason: "a member is longer than the 4 bytes that the relay looks up",
		},
		{
			name: "failure policy member", doc: snapshotDoc + "    onError: member\n",
			members: []string{memberAlice}, pull: true, wantReason: "failure policy",
		},
		{
			name: "member that is a number", doc: snapshotDoc, members: []string{"42"}, pull: true,
			wantReason: "spelled as a number",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			source := segmenttest.NewMemorySource(map[string][]string{audienceSegmentName: tt.members})
			builder := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{
				SegmentStores: segmentruntime.StoreTable{connAudiences: {Kind: kindRedis, Capabilities: bothStore()}},
				Segments: &segmentruntime.Env{
					Binder:   &memBinder{source: source},
					Resolver: resolverOf(tt.maxIDBytes),
				},
				Inline: &flagruntime.InlineLimits{IDs: tt.maxIDs, Bytes: tt.maxBytes},
			})

			set := buildAndCommit(t, builder, snapshotContent(t, 1, tt.doc, "v")).Runtime.FlagSets["a"]

			if tt.pull {
				refresh(t, set, 1)

				if tt.failAfter {
					source.Fail(segmenttest.OpMembers, errStoreDown)
					source.Set(audienceSegmentName, []string{"mallory"})
					require.Error(t, set.Segments.View.RefreshVersions(t.Context(), time.Unix(200, 0)))
				}

				set = buildAndCommit(t, builder, snapshotContent(t, 2, tt.doc, "v")).Runtime.FlagSets["a"]
			}

			assert.Equal(t, tt.wantAwaited, set.AwaitedSnapshots())

			inlined, reason := set.InProcess(snapshotFlag)

			if tt.wantQuery != "" {
				require.NotNil(t, inlined)
				assert.Empty(t, reason)
				assert.Equal(t, tt.wantQuery, *inlined.GetRules()[0].Query)

				return
			}

			assert.Nil(t, inlined)
			assert.Contains(t, reason, tt.wantReason)
			assert.NotContains(t, reason, memberAlice)
		})
	}
}

// The configuration identity of a flag set follows the members of its snapshot segments: another set changes it, a
// refresh that brings the same members does not.
func TestFlagSet_ConfigETag_FollowsSnapshotMembers(t *testing.T) {
	t.Parallel()

	source := segmenttest.NewMemorySource(map[string][]string{audienceSegmentName: {memberAlice}})
	builder := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{
		SegmentStores: segmentruntime.StoreTable{connAudiences: {Kind: kindRedis, Capabilities: bothStore()}},
		Segments:      &segmentruntime.Env{Binder: &memBinder{source: source}},
	})

	set := buildAndCommit(t, builder, snapshotContent(t, 1, snapshotDoc, "v")).Runtime.FlagSets["a"]
	notLoaded := set.ConfigETag()

	step := 1
	next := func(members []string) *flagruntime.FlagSet {
		t.Helper()

		if members != nil {
			source.Set(audienceSegmentName, members)
		}

		refresh(t, set, step)

		step++

		built := buildAndCommit(t, builder, snapshotContent(t, uint64(step), snapshotDoc, "v"))
		set = built.Runtime.FlagSets["a"]

		return set
	}

	loaded := next([]string{memberAlice}).ConfigETag()
	assert.NotEqual(t, notLoaded, loaded, "the first pull changes what is served")

	same := next([]string{memberAlice}) // a new version with the same members
	assert.Equal(t, loaded, same.ConfigETag(), "a refresh with the same members changes nothing")

	other := next([]string{memberAlice, bobKey}).ConfigETag()
	assert.NotEqual(t, loaded, other)

	inlined, _ := set.InProcess(snapshotFlag)
	require.NotNil(t, inlined)
	assert.Equal(t, snapshotMember, *inlined.GetRules()[0].Query)

	back := next([]string{memberAlice}).ConfigETag()
	assert.Equal(t, loaded, back, "the tag depends on the members, not on the history")
}

// A refresh moves the flag sets that name the snapshot through the engine: the new form is served, and the change is
// told to the consumer, with the identity that the flag set serves.
func TestEngine_SnapshotChanged_ServesTheNewMembers(t *testing.T) {
	t.Parallel()

	source := segmenttest.NewMemorySource(map[string][]string{audienceSegmentName: {memberAlice}})
	harness := newRig(t, flagruntime.Hooks{},
		flagruntime.WithSegmentStores(segmentruntime.StoreTable{
			connAudiences: {Kind: kindRedis, Capabilities: bothStore()},
		}),
		flagruntime.WithSegments(&segmentruntime.Env{Binder: &memBinder{source: source}}),
	)
	harness.start()

	harness.feed(snapshotContent(t, 1, snapshotDoc, "v"))

	first := harness.nextChange()
	require.NotNil(t, first.Config)

	_, reason := harness.holder.Load().FlagSets["a"].InProcess(snapshotFlag)
	require.Contains(t, reason, "not loaded yet")

	for step, members := range [][]string{{memberAlice, bobKey}, {memberAlice, bobKey, carolKey}} {
		source.Set(audienceSegmentName, members)
		refresh(t, harness.holder.Load().FlagSets["a"], step+1)
		harness.eng.SnapshotChanged()

		change := harness.nextChange()
		require.Contains(t, change.Diff.Updated, snapshotFlag)

		served := harness.holder.Load().FlagSets["a"]
		assert.Equal(t, served.ConfigETag(), change.Config.ETag)
		assert.NotEqual(t, first.Config.ETag, change.Config.ETag)

		first = change
	}

	inlined, reason := harness.holder.Load().FlagSets["a"].InProcess(snapshotFlag)
	require.NotNil(t, inlined, reason)
	assert.Equal(t, `(targetingKey in ["alice","bob","carol"])`, *inlined.GetRules()[0].Query)
}

// A refresh and a reload that race end with a served form that matches the latest flags and the latest members.
func TestEngine_SnapshotChanged_RacesAReload(t *testing.T) {
	t.Parallel()

	source := segmenttest.NewMemorySource(map[string][]string{audienceSegmentName: {"m0"}})
	harness := newRig(t, flagruntime.Hooks{},
		flagruntime.WithSegmentStores(segmentruntime.StoreTable{
			connAudiences: {Kind: kindRedis, Capabilities: bothStore()},
		}),
		flagruntime.WithSegments(&segmentruntime.Env{Binder: &memBinder{source: source}}),
		flagruntime.WithChangeBuffer(4096),
	)
	harness.start()

	harness.feed(snapshotContent(t, 1, snapshotDoc, "v0"))

	const rounds = 40

	for i := 1; i <= rounds; i++ {
		marker := fmt.Sprintf("v%d", i)

		// the reload is handed over first and the refresh right after it, so the two meet in the loop
		harness.eng.Submit(snapshotContent(t, uint64(i+1), snapshotDoc, marker))

		source.Set(audienceSegmentName, []string{fmt.Sprintf("m%d", i)})
		refresh(t, harness.holder.Load().FlagSets["a"], i)
		harness.eng.SnapshotChanged()
	}

	wantQuery := fmt.Sprintf(`(targetingKey in ["m%d"])`, rounds)
	wantMarker := fmt.Sprintf("v%d", rounds)

	assert.Eventually(t, func() bool {
		inlined, _ := harness.holder.Load().FlagSets["a"].InProcess(snapshotFlag)
		if inlined == nil {
			return false
		}

		on := inlined.GetVariations()["on"]

		return *inlined.GetRules()[0].Query == wantQuery && on != nil && *on == wantMarker
	}, waitBound, 5*time.Millisecond, "the served form follows the latest flags and the latest members")

	served := harness.holder.Load().FlagSets["a"]

	// a fresh build of the same flags and members serves the same configuration
	fresh := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{
		SegmentStores: segmentruntime.StoreTable{connAudiences: {Kind: kindRedis, Capabilities: bothStore()}},
		Segments:      &segmentruntime.Env{Binder: &memBinder{source: source}},
	})
	freshSet := buildAndCommit(t, fresh, snapshotContent(t, 1, snapshotDoc, wantMarker)).Runtime.FlagSets["a"]
	refresh(t, freshSet, 1)

	freshSet = buildAndCommit(t, fresh, snapshotContent(t, 2, snapshotDoc, wantMarker)).Runtime.FlagSets["a"]

	assert.Equal(t, freshSet.ConfigETag(), served.ConfigETag())
	assert.NotContains(t, wantQuery, "segment(")
}

// The members written into the rules of a snapshot segment give the answer that the relay gives from the held set, for
// members and non-members alike, with the plain attribute kinds a client sends.
func TestFlagSet_InProcess_SnapshotEqualsTheRelayAnswer(t *testing.T) {
	t.Parallel()

	members := []string{memberAlice, bobKey, "Carol", "ünï ☃", "a b"}
	source := segmenttest.NewMemorySource(map[string][]string{audienceSegmentName: members})
	builder := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{
		SegmentStores: segmentruntime.StoreTable{connAudiences: {Kind: kindRedis, Capabilities: bothStore()}},
		Segments:      &segmentruntime.Env{Binder: &memBinder{source: source}},
	})

	set := buildAndCommit(t, builder, snapshotContent(t, 1, snapshotDoc, "v")).Runtime.FlagSets["a"]
	refresh(t, set, 1)

	set = buildAndCommit(t, builder, snapshotContent(t, 2, snapshotDoc, "v")).Runtime.FlagSets["a"]

	inlined, reason := set.InProcess(snapshotFlag)
	require.NotNil(t, inlined, reason)

	svc := newService(t)
	eval := flagruntime.NewEvaluator(svc, nil)

	probes := []string{
		memberAlice, "ALICE", bobKey, carolKey, "Carol", "", " alice", "ünï ☃", "a b", "a  b", "stranger",
	}

	for _, key := range probes {
		t.Run(key, func(t *testing.T) {
			t.Parallel()

			evalCtx := ffcontext.NewEvaluationContext(key)

			want, err := eval.StringVariationDetails(t.Context(), set, snapshotFlag, evalCtx, "default")
			require.NoError(t, err)

			_, got := inlined.Value(snapshotFlag, evalCtx, flagdef.Context{Service: svc})

			assert.Equal(t, want.VariationType, got.Variant)
		})
	}
}

// resolverOf is the resolver settings with the longest id that the relay looks up, nil (the defaults) for zero.
func resolverOf(maxIDBytes int) *bootstrap.SegmentResolver {
	if maxIDBytes == 0 {
		return nil
	}

	return &bootstrap.SegmentResolver{MaxIDBytes: &maxIDBytes}
}
