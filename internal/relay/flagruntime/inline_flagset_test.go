package flagruntime_test

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
)

// the bytes that one use of the audience segment writes into a rule: `(targetingKey in ["alice","carol"])`, the
// two parentheses of the parser included.
const audienceUseBytes = 35

// manyFlagsYAML is count flags, f00 to f99 at most, that each use the segment audience.
func manyFlagsYAML(count int) string {
	var out strings.Builder

	for i := range count {
		fmt.Fprintf(&out, `f%02d:
  variations: {on: true, off: false}
  targeting:
    - {name: audience, query: 'targetingKey in segment("audience")', variation: on}
  defaultRule: {name: default, variation: off}
`, i)
	}

	return out.String()
}

func audienceContent(tb testing.TB, flags, doc string, keys []string) *flagruntime.Content {
	tb.Helper()

	return content(1, objs{
		"f1":      obj(flagruntime.KindFlags, []byte(flags)),
		segObject: segObj(doc),
		setsName: setsObj(tb, flagspec.FlagSet{
			Name: "a", Sources: src("f1"), SegmentSources: []string{segObject}, APIKeys: keys,
		}),
	})
}

// A flag set without API keys is public: the members of its segments are never written into its rules, static or
// snapshot, and the flag is served in the refused form that says the server must evaluate it. A flag set with keys is
// served with the members.
func TestFlagSet_InProcess_PublicFlagSet(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		doc          string
		keys         []string
		snapshot     bool
		wantInlined  bool
		wantRequires bool
	}{
		{name: "keyed, static", doc: staticAudienceDoc, keys: []string{keyA}, wantInlined: true},
		{name: "keyed, snapshot", doc: snapshotDoc, keys: []string{keyA}, snapshot: true, wantInlined: true},
		{name: "keyless, static", doc: staticAudienceDoc, wantRequires: true},
		{name: "keyless, snapshot", doc: snapshotDoc, snapshot: true, wantRequires: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			source := segmenttest.NewMemorySource(map[string][]string{audienceSegmentName: {memberAlice, "carol"}})
			builder := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{
				SegmentStores: segmentruntime.StoreTable{connAudiences: {Kind: kindRedis, Capabilities: bothStore()}},
				Segments:      &segmentruntime.Env{Binder: &memBinder{source: source}},
			})

			flags := manyFlagsYAML(1)
			runtime := buildAndCommit(t, builder, audienceContent(t, flags, tt.doc, tt.keys)).Runtime

			if tt.snapshot {
				refresh(t, runtime.FlagSets["a"], 1)

				runtime = buildAndCommit(t, builder, audienceContent(t, flags, tt.doc, tt.keys)).Runtime
			}

			served := []*flagruntime.FlagSet{runtime.FlagSets["a"]}
			if tt.keys == nil {
				require.NotNil(t, runtime.Public)

				served = append(served, runtime.Public)
			}

			for _, set := range served {
				inlined, reason := set.InProcess("f00")
				_, requires := set.SegmentUse("f00")

				assert.Equal(t, tt.wantRequires, requires)

				if tt.wantInlined {
					require.NotNil(t, inlined)
					assert.Empty(t, reason)
					assert.Contains(t, *inlined.GetRules()[0].Query, `"alice","carol"`)

					continue
				}

				assert.Nil(t, inlined)
				assert.Equal(t, flagruntime.PublicSetRefusal, reason)
				assert.Contains(t, reason, "public flag set")
				assert.NotContains(t, reason, memberAlice)
			}
		})
	}
}

// The segments of the flags of one flag set take at most maxInlinedFlagSetBytes in all: the flags are taken in the
// order of their keys, the first ones are written and the rest are refused with a reason that names the bound.
func TestFlagSet_InProcess_FlagSetBound(t *testing.T) {
	t.Parallel()

	const flagsCount = 8

	tests := []struct {
		name        string
		bound       int
		wantInlined int
	}{
		{name: "room for none", bound: audienceUseBytes - 1, wantInlined: 0},
		{name: "room for three", bound: audienceUseBytes*3 + audienceUseBytes - 1, wantInlined: 3},
		{name: "room for all", bound: audienceUseBytes * flagsCount, wantInlined: flagsCount},
		{name: "default bound", bound: 0, wantInlined: flagsCount},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			builder := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{
				Inline: &flagruntime.InlineLimits{FlagSetBytes: tt.bound},
			})

			set := buildAndCommit(t, builder, audienceContent(t, manyFlagsYAML(flagsCount), staticAudienceDoc,
				[]string{keyA})).Runtime.FlagSets["a"]

			for i := range flagsCount {
				key := fmt.Sprintf("f%02d", i)
				inlined, reason := set.InProcess(key)

				if i < tt.wantInlined {
					require.NotNil(t, inlined, key)
					assert.Empty(t, reason)

					continue
				}

				assert.Nil(t, inlined, key)
				assert.Contains(t, reason, "the flags of the flag set would take more than")
				assert.NotContains(t, reason, memberAlice)
			}
		})
	}
}

// A refresh that brings the same members changes nothing that is served: the engine stores no other runtime, however
// many such refreshes come, and a refresh with other members stores exactly one.
func TestEngine_SnapshotChanged_IdenticalRefreshStoresNothing(t *testing.T) {
	t.Parallel()

	source := segmenttest.NewMemorySource(map[string][]string{audienceSegmentName: {memberAlice, bobKey}})
	harness := newRig(t, flagruntime.Hooks{},
		flagruntime.WithSegmentStores(segmentruntime.StoreTable{
			connAudiences: {Kind: kindRedis, Capabilities: bothStore()},
		}),
		flagruntime.WithSegments(&segmentruntime.Env{Binder: &memBinder{source: source}}),
	)
	harness.start()

	harness.feed(snapshotContent(t, 1, snapshotDoc, "v"))
	harness.nextChange()

	refresh(t, harness.holder.Load().FlagSets["a"], 1)
	harness.eng.SnapshotChanged()
	harness.nextChange()

	stored := harness.holder.Load().Snapshot

	for step := 2; step < 8; step++ {
		source.Set(audienceSegmentName, []string{bobKey, memberAlice}) // a new version token, the same members
		refresh(t, harness.holder.Load().FlagSets["a"], step)
		harness.eng.SnapshotChanged()
	}

	source.Set(audienceSegmentName, []string{bobKey, memberAlice, carolKey})
	refresh(t, harness.holder.Load().FlagSets["a"], 9)
	harness.eng.SnapshotChanged()
	harness.nextChange()

	assert.Equal(t, stored+1, harness.holder.Load().Snapshot, "only the refresh with other members stored a runtime")
}

// A snapshot segment that is missing under the default policy, polled again and again, never stores a runtime after the
// first one that shows it empty.
func TestEngine_SnapshotChanged_MissingSegmentStoresOnce(t *testing.T) {
	t.Parallel()

	source := segmenttest.NewMemorySource(map[string][]string{})
	harness := newRig(t, flagruntime.Hooks{},
		flagruntime.WithSegmentStores(segmentruntime.StoreTable{
			connAudiences: {Kind: kindRedis, Capabilities: bothStore()},
		}),
		flagruntime.WithSegments(&segmentruntime.Env{Binder: &memBinder{source: source}}),
	)
	harness.start()

	harness.feed(snapshotContent(t, 1, snapshotDoc, "v"))
	harness.nextChange()

	// the first poll shows the segment missing (an empty set, no pull error for the engine)
	//nolint:errcheck // test checks concurrency or faults; return error not under test
	_ = harness.holder.Load().FlagSets["a"].Segments.View.RefreshVersions(t.Context(), time.Unix(100, 0))

	harness.eng.SnapshotChanged()
	harness.nextChange()

	stored := harness.holder.Load().Snapshot

	for step := 2; step < 8; step++ {
		view := harness.holder.Load().FlagSets["a"].Segments.View
		//nolint:errcheck // test checks concurrency or faults; return error not under test
		_ = view.RefreshVersions(t.Context(), time.Unix(int64(step)*100, 0))

		harness.eng.SnapshotChanged()
	}

	// a marker reload ends the wait: once it is stored, every wake-up before it has been handled
	harness.feed(snapshotContent(t, 2, snapshotDoc, "w"))
	harness.nextChange()

	assert.Equal(t, stored+1, harness.holder.Load().Snapshot, "only the marker reload stored a runtime")
}
