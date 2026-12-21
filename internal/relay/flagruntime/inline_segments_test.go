package flagruntime_test

import (
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
)

const (
	memberFlag = "member-flag"
	twoFlag    = "two-flag"
)

// wantMembers is the term that replaces the segment of the members alice, bob and 007.
const wantMembers = `(targetingKey in ["007","alice","bob"])`

const inlineFlagsYAML = `
member-flag:
  variations: {on: true, off: false}
  targeting:
    - {name: members, query: 'targetingKey in segment("small")', variation: on}
  defaultRule: {name: default, variation: off}
two-flag:
  variations: {on: true, off: false}
  targeting:
    - {name: both, query: 'targetingKey in segment("small") and not (targetingKey in segment("empty"))', variation: on}
  defaultRule: {name: default, variation: off}
big-flag:
  variations: {on: true, off: false}
  targeting:
    - {name: members, query: 'targetingKey in segment("many")', variation: on}
  defaultRule: {name: default, variation: off}
long-flag:
  variations: {on: true, off: false}
  targeting:
    - {name: members, query: 'targetingKey in segment("long")', variation: on}
  defaultRule: {name: default, variation: off}
quote-flag:
  variations: {on: true, off: false}
  targeting:
    - {name: members, query: 'targetingKey in segment("quoted")', variation: on}
  defaultRule: {name: default, variation: off}
number-flag:
  variations: {on: true, off: false}
  targeting:
    - {name: members, query: 'targetingKey in segment("ids")', variation: on}
  defaultRule: {name: default, variation: off}
linefeed-flag:
  variations: {on: true, off: false}
  targeting:
    - {name: members, query: 'targetingKey in segment("split")', variation: on}
  defaultRule: {name: default, variation: off}
sched-flag:
  variations: {on: true, off: false}
  defaultRule: {name: default, variation: off}
  scheduledRollout:
    - date: 2030-01-01T00:00:00Z
      targeting:
        - {name: members, query: 'targetingKey in segment("small")', variation: on}
      scheduledRollout:
        - date: 2031-01-01T00:00:00Z
          targeting:
            - {name: members, query: 'targetingKey in segment("small")', variation: on}
store-flag:
  variations: {on: true, off: false}
  targeting:
    - {name: members, query: 'targetingKey in segment("audience")', variation: on}
  defaultRule: {name: default, variation: off}
`

func inlineSegments(members string) string {
	return segHeader + "  - name: small\n    members: [" + members + "]\n" +
		"  - name: empty\n    members: []\n" +
		"  - name: many\n    members: [a, b, c, d]\n" + // one above the bound of 3 ids
		"  - name: long\n    members: [aaaaaaaaaaaaaaaaaaaaaaaaa]\n" + // above the bound of 20 bytes
		"  - name: ids\n    members: ['42']\n" +
		"  - name: split\n    members: [\"a\\nb\"]\n" +
		"  - name: quoted\n    members: ['say \"hi\"']\n" +
		"  - name: audience\n    connection: audiences\n    mode: lookup\n"
}

func inlineRuntime(t *testing.T, members string, opts *flagruntime.BuilderOptions) *flagruntime.FlagSet {
	t.Helper()

	run := buildAndCommit(t, flagruntime.NewBuilder(newService(t), *opts), content(1, objs{
		"f1":      obj(flagruntime.KindFlags, []byte(inlineFlagsYAML)),
		segObject: segObj(inlineSegments(members)),
		setsName: setsObj(t, flagspec.FlagSet{
			Name: "a", Sources: src("f1"), SegmentSources: []string{segObject}, APIKeys: []string{keyA},
		}),
	})).Runtime

	return run.FlagSets["a"]
}

// A flag whose segments are static and within the bounds is served with the members written in its rules; one above a
// bound, with a member that cannot be written, or with a segment in a store keeps the refused form, and the reason
// says what stops it.
func TestFlagSet_InProcess_Inlining(t *testing.T) {
	t.Parallel()

	set := inlineRuntime(t, `alice, bob, "007"`, &flagruntime.BuilderOptions{
		Inline: &flagruntime.InlineLimits{IDs: 3, Bytes: 20},
	})

	tests := []struct {
		flag        string
		wantQuery   string
		wantReasons []string
	}{
		{flag: memberFlag, wantQuery: wantMembers},
		{flag: twoFlag, wantQuery: wantMembers + ` and not ((targetingKey pr and not (targetingKey pr)))`},
		{flag: "big-flag", wantReasons: []string{"a segment has 4 ids, the bound is 3", "evaluate it on the relay"}},
		{flag: "long-flag", wantReasons: []string{"a segment has 25 bytes of ids, the bound is 20"}},
		{flag: "quote-flag", wantReasons: []string{"a member holds text that cannot be written"}},
		{flag: "number-flag", wantReasons: []string{"or is spelled as a number"}},
		{flag: "linefeed-flag", wantReasons: []string{"a control character"}},
		{flag: "store-flag", wantReasons: []string{flagdef.LookupSegmentRefusal}},
	}

	for _, tt := range tests {
		t.Run(tt.flag, func(t *testing.T) {
			t.Parallel()

			inlined, refusal := set.InProcess(tt.flag)

			if tt.wantQuery != "" {
				require.NotNil(t, inlined)
				assert.Empty(t, refusal)
				assert.Equal(t, tt.wantQuery, *inlined.GetRules()[0].Query)

				return
			}

			assert.Nil(t, inlined)

			for _, fragment := range tt.wantReasons {
				assert.Contains(t, refusal, fragment)
			}

			assert.NotContains(t, refusal, "alice", "the reason names no member")
		})
	}
}

// The bounds are inclusive: a segment at the bound is inlined, one over is refused.
func TestFlagSet_InProcess_BoundIsInclusive(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name      string
		ids       int
		wantInlin bool
	}{{name: "at the bound", ids: 4, wantInlin: true}, {name: "one over", ids: 3}} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			limits := &flagruntime.InlineLimits{IDs: tt.ids}
			set := inlineRuntime(t, "alice", &flagruntime.BuilderOptions{Inline: limits})
			inlined, _ := set.InProcess("big-flag")
			assert.Equal(t, tt.wantInlin, inlined != nil)
		})
	}
}

// The tag of the configuration answer follows the members of an inlined segment, and not a member that is left out of
// the answer.
func TestEvaluator_ConfigTag_FollowsInlinedMembers(t *testing.T) {
	t.Parallel()

	eval := flagruntime.NewEvaluator(newService(t), nil)
	tag := func(members string) uint64 {
		got, ok := eval.ConfigTag(inlineRuntime(t, members, &flagruntime.BuilderOptions{}), []string{memberFlag})
		require.True(t, ok)

		return got
	}

	same := tag("alice, bob")
	assert.Equal(t, same, tag("alice, bob"))
	assert.NotEqual(t, tag("alice, bob"), tag("alice, bob, carol"))
	assert.NotEqual(t, tag("alice, bob"), tag("alice"))

	body := func(members string) string {
		out, _, ok := eval.ConfigBody(inlineRuntime(t, members, &flagruntime.BuilderOptions{}), []string{memberFlag})
		require.True(t, ok)

		return string(out)
	}

	assert.Contains(t, body("alice, carol"), "carol")
	assert.NotContains(t, body("alice"), "carol")
}

// No served body of the configuration route holds a segment call: a flag that is not refused has the members in its
// rules (in every scheduled step, nested steps too), and a refused flag has no rules.
func TestEvaluator_ConfigBody_HasNoSegmentCall(t *testing.T) {
	t.Parallel()

	set := inlineRuntime(t, `alice, bob, "007"`, &flagruntime.BuilderOptions{
		Inline: &flagruntime.InlineLimits{IDs: 3, Bytes: 20},
	})
	eval := flagruntime.NewEvaluator(newService(t), nil)
	flags := []string{
		memberFlag, twoFlag, "big-flag", "long-flag", "quote-flag", "number-flag", "linefeed-flag", "sched-flag",
		"store-flag",
	}

	for _, key := range flags {
		t.Run(key, func(t *testing.T) {
			t.Parallel()

			body, _, ok := eval.ConfigBody(set, []string{key})
			require.True(t, ok)
			assert.NotContains(t, string(body), "segment(")
			assert.NotContains(t, string(body), `segment(\"`)
		})
	}

	body, _, _ := eval.ConfigBody(set, []string{"sched-flag"})
	assert.Equal(t, 2, strings.Count(string(body), `\"007\"`), "both steps hold the members: %s", body)
}

// The members of the segments of one flag that are written into its rules are bounded by what is emitted, over all the
// uses: three uses of a segment of 1000 ids fit, four do not.
func TestFlagSet_InProcess_FlagByteBound(t *testing.T) {
	t.Parallel()

	ids := make([]string, 0, flagruntime.DefaultMaxInlinedSegmentIDs)
	for i := range flagruntime.DefaultMaxInlinedSegmentIDs {
		ids = append(ids, fmt.Sprintf("%s%04d", strings.Repeat("x", 59), i)) // 63 bytes
	}

	segments := segHeader + "  - name: wide\n    members: [" + strings.Join(ids, ", ") + "]\n"

	for _, tt := range []struct {
		name      string
		uses      int
		wantInlin bool
	}{{name: "at the bound", uses: 3, wantInlin: true}, {name: "over the bound", uses: 4}} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			terms := strings.TrimSuffix(strings.Repeat(`targetingKey in segment("wide") or `, tt.uses), " or ")
			flags := "wide-flag:\n  variations: {on: true, off: false}\n  targeting:\n    - {name: m, query: '" +
				terms + "', variation: on}\n  defaultRule: {name: default, variation: off}\n"

			builder := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{})
			run := buildAndCommit(t, builder, content(1, objs{
				"f1":      obj(flagruntime.KindFlags, []byte(flags)),
				segObject: segObj(segments),
				setsName: setsObj(t, flagspec.FlagSet{
					Name: "a", Sources: src("f1"), SegmentSources: []string{segObject}, APIKeys: []string{keyA},
				}),
			})).Runtime

			inlined, refusal := run.FlagSets["a"].InProcess("wide-flag")
			assert.Equal(t, tt.wantInlin, inlined != nil, refusal)

			if !tt.wantInlin {
				assert.Contains(t, refusal, "bytes of ids in its rules")
			}
		})
	}
}

// The members that all the flags of one flag set write into their rules are bounded together, in the order of the flag
// keys: big-flag (the first that is written, 33 bytes) leaves 27 of a bound of 60, so the flags after it keep the
// refused form with the bound of the flag set in the reason. The limit that is not set is the default of 8 MiB, which
// holds them all.
func TestFlagSet_InProcess_FlagSetByteBound(t *testing.T) {
	t.Parallel()

	tests := []struct {
		limits     *flagruntime.InlineLimits
		name       string
		wantBigIn  bool
		wantMember bool
	}{
		{
			name:      "the bound of the flag set is used up",
			limits:    &flagruntime.InlineLimits{FlagSetBytes: 60},
			wantBigIn: true,
		},
		{
			name:   "the default bound holds all",
			limits: &flagruntime.InlineLimits{}, wantBigIn: true, wantMember: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			set := inlineRuntime(t, `alice, bob, "007"`, &flagruntime.BuilderOptions{
				Inline: &flagruntime.InlineLimits{IDs: 4, FlagSetBytes: tt.limits.FlagSetBytes},
			})

			big, _ := set.InProcess("big-flag")
			assert.Equal(t, tt.wantBigIn, big != nil)

			for _, key := range []string{memberFlag, twoFlag} {
				inlined, refusal := set.InProcess(key)
				assert.Equal(t, tt.wantMember, inlined != nil, key)

				if !tt.wantMember {
					assert.Contains(t, refusal, "the flags of the flag set would take more than 60 bytes of ids", key)
				}
			}
		})
	}
}

// Concurrent callers asking for InProcess, ConfigTag and ConfigBody on a lazily inlined FlagSet all agree.
func TestFlagSet_InProcess_LazyConcurrent(t *testing.T) {
	t.Parallel()

	set := inlineRuntime(t, `alice, bob, "007"`, &flagruntime.BuilderOptions{
		Inline: &flagruntime.InlineLimits{IDs: 3, Bytes: 20},
	})
	eval := flagruntime.NewEvaluator(newService(t), nil)

	wantTag, ok := eval.ConfigTag(set, []string{memberFlag})
	require.True(t, ok)

	// Run on a fresh FlagSet so every goroutine races into ensureInlined together.
	fresh := inlineRuntime(t, `alice, bob, "007"`, &flagruntime.BuilderOptions{
		Inline: &flagruntime.InlineLimits{IDs: 3, Bytes: 20},
	})

	var wg sync.WaitGroup

	for range 8 {
		wg.Go(func() {
			inlined, refusal := fresh.InProcess(memberFlag)
			assert.NotNil(t, inlined)
			assert.Empty(t, refusal)

			if inlined != nil {
				assert.Equal(t, wantMembers, *inlined.GetRules()[0].Query)
			}

			tag, tagOK := eval.ConfigTag(fresh, []string{memberFlag})
			assert.True(t, tagOK)
			assert.Equal(t, wantTag, tag)

			body, count, bodyOK := eval.ConfigBody(fresh, []string{memberFlag})
			assert.True(t, bodyOK)
			assert.Equal(t, 1, count)
			assert.Contains(t, string(body), `\"alice\",\"bob\"`)
		})
	}

	wg.Wait()
}

// WithInProcessEvaluation(false) suppresses the in-process refusal warning log on reload.
func TestEngine_WithInProcessEvaluation_SkipsRefusalLog(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		inProcess bool
		wantWarn  int
	}{
		{name: "enabled logs refusal warning", inProcess: true, wantWarn: 1},
		{name: "disabled skips refusal warning", inProcess: false, wantWarn: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			handler := newRecordingHandler()
			rig := newRigLogger(t, slog.New(handler), flagruntime.Hooks{},
				flagruntime.WithInProcessEvaluation(tt.inProcess))
			rig.start()

			rig.feed(content(1, objs{
				"f1":      obj(flagruntime.KindFlags, []byte(inlineFlagsYAML)),
				segObject: segObj(inlineSegments(`alice, bob`)),
				setsName: setsObj(t, flagspec.FlagSet{
					Name: "a", Sources: src("f1"), SegmentSources: []string{segObject}, APIKeys: []string{keyA},
				}),
			}))

			handler.mu.Lock()
			lines := append([]string(nil), *handler.records...)
			handler.mu.Unlock()

			warns := 0

			for _, line := range lines {
				if strings.Contains(line, "served disabled to in-process providers") {
					warns++
				}
			}

			assert.Equal(t, tt.wantWarn, warns)
		})
	}
}

// DisableInProcess skips wide-number refusal scans, snapshot capture, and lazy segment inlining while preserving
// segment catalogs and remote evaluation.
func TestBuilder_DisableInProcess(t *testing.T) {
	t.Parallel()

	const wideAndStaticYAML = `
wide-num:
  variations: {on: 3000000000, off: 7}
  defaultRule: {name: default, variation: on}
member-flag:
  variations: {on: true, off: false}
  targeting:
    - {name: members, query: 'targetingKey in segment("small")', variation: on}
  defaultRule: {name: default, variation: off}
`

	const wideAndStaticJSON = `{
  "wide-num": {
    "variations": {"on": 3000000000, "off": 7},
    "defaultRule": {"name": "default", "variation": "on"}
  },
  "member-flag": {
    "variations": {"on": true, "off": false},
    "targeting": [{"name": "members", "query": "targetingKey in segment(\"small\")", "variation": "on"}],
    "defaultRule": {"name": "default", "variation": "off"}
  }
}`

	tests := []struct {
		name             string
		format           string
		data             string
		disableInProcess bool
		wantWide         bool
		wantInlined      bool
	}{
		{
			name:             "yaml enabled scans wide and inlines",
			format:           flagspec.FormatYAML,
			data:             wideAndStaticYAML,
			disableInProcess: false,
			wantWide:         true,
			wantInlined:      true,
		},
		{
			name:             "yaml disabled skips wide and inlining",
			format:           flagspec.FormatYAML,
			data:             wideAndStaticYAML,
			disableInProcess: true,
		},
		{
			name:             "json disabled skips wide and inlining",
			format:           flagspec.FormatJSON,
			data:             wideAndStaticJSON,
			disableInProcess: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			flagObj := obj(flagruntime.KindFlags, []byte(tt.data))
			flagObj.Format = tt.format

			svc := newService(t)
			builder := flagruntime.NewBuilder(svc, flagruntime.BuilderOptions{
				DisableInProcess: tt.disableInProcess,
			})
			run := buildAndCommit(t, builder, content(1, objs{
				"f1":      flagObj,
				segObject: segObj(inlineSegments(`alice, bob`)),
				setsName: setsObj(t, flagspec.FlagSet{
					Name: "a", Sources: src("f1"), SegmentSources: []string{segObject}, APIKeys: []string{keyA},
				}),
			})).Runtime
			set := run.FlagSets["a"]

			wideRefusal := set.WideNumberRefusal("wide-num")
			assert.Equal(t, tt.wantWide, wideRefusal != "", "wide refusal: %q", wideRefusal)

			inlined, refusal := set.InProcess(memberFlag)
			assert.Equal(t, tt.wantInlined, inlined != nil, "inlined refusal: %q", refusal)
			assert.Empty(t, refusal)
			assert.Empty(t, set.AwaitedSnapshots())

			assert.NotNil(t, set.SegmentCatalogFor(memberFlag))

			eval := flagruntime.NewEvaluator(svc, nil)
			got, err := eval.BoolVariationDetails(
				t.Context(), set, memberFlag, ffcontext.NewEvaluationContext(memberAlice), false,
			)
			require.NoError(t, err)
			assert.True(t, got.Value)
		})
	}
}

// WithInProcessEvaluation(false) skips snapshot capture and SnapshotChanged rebuilds while remote evaluation continues
// to read live snapshot members from the view.
func TestEngine_WithInProcessEvaluation_SkipsSnapshotAndWideWork(t *testing.T) {
	t.Parallel()

	source := segmenttest.NewMemorySource(map[string][]string{audienceSegmentName: {memberAlice}})
	harness := newRig(t, flagruntime.Hooks{},
		flagruntime.WithInProcessEvaluation(false),
		flagruntime.WithSegmentStores(segmentruntime.StoreTable{
			connAudiences: {Kind: kindRedis, Capabilities: bothStore()},
		}),
		flagruntime.WithSegments(&segmentruntime.Env{Binder: &memBinder{source: source}}),
	)
	harness.start()

	const wideAndSnapYAML = `
wide-num:
  variations: {on: 3000000000, off: 7}
  defaultRule: {name: default, variation: on}
audience-flag:
  variations: {on: "v", off: "off"}
  targeting:
    - {name: audience, query: 'targetingKey in segment("audience")', variation: on}
  defaultRule: {name: default, variation: off}
`

	doc := func(gen uint64) *flagruntime.Content {
		return content(gen, objs{
			"f1":      obj(flagruntime.KindFlags, []byte(wideAndSnapYAML)),
			segObject: segObj(snapshotDoc),
			setsName: setsObj(t, flagspec.FlagSet{
				Name: "a", Sources: src("f1"), SegmentSources: []string{segObject}, APIKeys: []string{keyA},
			}),
		})
	}

	harness.feed(doc(1))
	_ = harness.nextChange()

	first := harness.holder.Load()
	set := first.FlagSets["a"]
	require.NotNil(t, set)
	assert.Empty(t, set.WideNumberRefusal("wide-num"))
	assert.Empty(t, set.AwaitedSnapshots())

	inlined, refusal := set.InProcess(snapshotFlag)
	assert.Nil(t, inlined)
	assert.Empty(t, refusal)

	source.Set(audienceSegmentName, []string{memberAlice, bobKey})
	refresh(t, set, 1)

	eval := flagruntime.NewEvaluator(newService(t), nil)
	got, err := eval.StringVariationDetails(
		t.Context(), set, snapshotFlag, ffcontext.NewEvaluationContext(bobKey), "default",
	)
	require.NoError(t, err)
	assert.Equal(t, "v", got.Value)

	harness.eng.SnapshotChanged()
	harness.feed(doc(2))

	after := harness.holder.Load()
	assert.Equal(t, uint64(2), after.Generation)
	assert.Equal(t, first.Snapshot+1, after.Snapshot, "only generation 2 swapped, no SnapshotChanged rebuild")
	assert.Same(t, set, after.FlagSets["a"])
	assert.Empty(t, harness.eng.Changes())
}

// An mtime-only redate (same content checksum, newer Modified timestamp) keeps lazy inlining intact.
func TestBuilder_Redate_PreservesLazyInlining(t *testing.T) {
	t.Parallel()

	builder := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{
		Inline: &flagruntime.InlineLimits{IDs: 3, Bytes: 20},
	})

	flag1 := obj(flagruntime.KindFlags, []byte(inlineFlagsYAML))
	flag1.Modified = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

	gen1 := buildAndCommit(t, builder, content(1, objs{
		"f1":      flag1,
		segObject: segObj(inlineSegments(`alice, bob, "007"`)),
		setsName: setsObj(t, flagspec.FlagSet{
			Name: "a", Sources: src("f1"), SegmentSources: []string{segObject}, APIKeys: []string{keyA},
		}),
	})).Runtime.FlagSets["a"]

	flag2 := obj(flagruntime.KindFlags, []byte(inlineFlagsYAML))
	flag2.Modified = time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)

	gen2 := buildAndCommit(t, builder, content(2, objs{
		"f1":      flag2,
		segObject: segObj(inlineSegments(`alice, bob, "007"`)),
		setsName: setsObj(t, flagspec.FlagSet{
			Name: "a", Sources: src("f1"), SegmentSources: []string{segObject}, APIKeys: []string{keyA},
		}),
	})).Runtime.FlagSets["a"]

	require.NotSame(t, gen1, gen2)

	inlined, refusal := gen2.InProcess(memberFlag)
	require.NotNil(t, inlined, refusal)
	assert.Empty(t, refusal)
	assert.Equal(t, wantMembers, *inlined.GetRules()[0].Query)
}
