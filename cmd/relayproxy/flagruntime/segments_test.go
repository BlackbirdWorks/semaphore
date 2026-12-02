package flagruntime_test

import (
	"maps"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/bootstrap"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagruntime"
	"github.com/blackbirdworks/semaphore/controlplane"
	"github.com/blackbirdworks/semaphore/controlplane/flagcheck"
	"github.com/blackbirdworks/semaphore/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/notifier"
)

const (
	segObject    = "people"
	goodSegments = "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - name: beta\n    members: [alice]\n"
	moreSegments = "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - name: beta\n    members: [alice, bob]\n" +
		"  - name: staff\n    connection: audiences\n"
	badSegments = "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - name: beta\n    members: [alice, alice]\n"
	garbage     = "apiVersion: semaphore/v1\nkind: Segments\nsegments: [\n"
)

func segObj(body string) flagruntime.Object { return obj(flagruntime.KindSegments, []byte(body)) }

// withSegmentSources is a flag-set document of two flag sets: a lists the segments object, b does not.
func withSegmentSources(tb testing.TB) flagruntime.Object {
	tb.Helper()

	return setsObj(
		tb,
		controlplane.FlagSet{
			Name:           "a",
			Sources:        src("f1"),
			SegmentSources: []string{segObject},
			APIKeys:        []string{keyA},
		},
		controlplane.FlagSet{Name: "b", Sources: src("f2"), APIKeys: []string{keyB}},
	)
}

func TestASegmentsObjectIsAcceptedAndReported(t *testing.T) {
	t.Parallel()

	builder := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{})
	all := objs{
		"f1":      flagsObj(1, "x"),
		"f2":      flagsObj(1, "z"),
		segObject: segObj(goodSegments),
		setsName:  withSegmentSources(t),
	}

	built := buildAndCommit(t, builder, content(1, all))

	assert.ElementsMatch(
		t,
		[]string{"a", "b"},
		mapKeys(built.Runtime.FlagSets),
		"the flag set that lists the segments object is served",
	)
	assert.Empty(t, built.Runtime.Status.Entries, "the segment source resolves")

	status := built.Runtime.Status.Objects[segObject]
	require.NotNil(t, status)
	assert.Equal(t, flagruntime.ObjectStatus{
		Name: segObject, Kind: flagruntime.KindSegments, State: flagruntime.ObjectOK,
		Checksum: controlplane.ChecksumOf([]byte(goodSegments)).Value, Flags: 1,
	}, *status, "the object shows in the status with its checksum and the number of segments")
}

func TestABadSegmentsObjectKeepsItsLastGoodContentAndTheFlagSets(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		bad       string
		wantState flagruntime.ObjectState
	}{
		{name: "it does not decode", bad: garbage, wantState: flagruntime.ObjectInvalid},
		{name: "it does not validate", bad: badSegments, wantState: flagruntime.ObjectInvalid},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			builder := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{})
			good := objs{
				"f1": flagsObj(
					1,
					"x",
				),
				"f2":      flagsObj(1, "z"),
				segObject: segObj(goodSegments),
				setsName:  withSegmentSources(t),
			}
			buildAndCommit(t, builder, content(1, good))

			built := buildAndCommit(t, builder, content(2, good.with(objs{segObject: segObj(tt.bad)})))

			status := built.Runtime.Status.Objects[segObject]
			require.NotNil(t, status)
			assert.Equal(t, tt.wantState, status.State)
			assert.Equal(
				t,
				controlplane.ChecksumOf([]byte(goodSegments)).Value,
				status.Checksum,
				"the last good content is kept",
			)
			assert.NotEmpty(t, status.Reason)
			assert.ElementsMatch(
				t,
				[]string{"a", "b"},
				mapKeys(built.Runtime.FlagSets),
				"both flag sets keep being served",
			)
			assert.Empty(t, built.Runtime.Status.Entries)
		})
	}
}

func TestASegmentsObjectThatWasNeverGoodDegradesOnlyTheFlagSetsThatListIt(t *testing.T) {
	t.Parallel()

	builder := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{})
	all := objs{
		"f1":      flagsObj(1, "x"),
		"f2":      flagsObj(1, "z"),
		segObject: segObj(garbage),
		setsName:  withSegmentSources(t),
	}

	built := buildAndCommit(t, builder, content(1, all))

	require.NotNil(t, built.Runtime.FlagSets["b"], "the flag set that does not list it is served")
	assert.Len(t, built.Runtime.FlagSets["b"].Flags, 1)
	assert.Equal(t, flagruntime.ObjectInvalid, built.Runtime.Status.Objects[segObject].State)

	var unresolved []flagruntime.EntryProblem

	for _, entry := range built.Runtime.Status.Entries {
		if entry.Code == controlplane.CodeUnresolvedSource {
			unresolved = append(unresolved, entry)
		}
	}

	require.Len(t, unresolved, 1, "the flag set that lists it has an invalid entry")
	assert.Contains(t, unresolved[0].Reason, `"people" is not an object of kind segments`)

	// the object becomes good: the flag set is built from its sources
	built = buildAndCommit(t, builder, content(2, all.with(objs{segObject: segObj(moreSegments)})))
	assert.ElementsMatch(t, []string{"a", "b"}, mapKeys(built.Runtime.FlagSets))
	assert.Empty(t, built.Runtime.Status.Entries, "it resolves now")
	assert.Equal(t, flagruntime.ObjectOK, built.Runtime.Status.Objects[segObject].State)
	assert.Equal(t, 2, built.Runtime.Status.Objects[segObject].Flags)

	// the object goes away: the name no longer resolves, the flag set keeps the flags it had
	gone := objs{"f1": all["f1"], "f2": all["f2"], setsName: all[setsName]}
	built = buildAndCommit(t, builder, content(3, gone))
	assert.NotContains(t, built.Runtime.Status.Objects, segObject)
	assert.NotNil(t, built.Runtime.FlagSets["a"], "the flag set keeps the flags it had")
}

func TestASwapOfSegmentsObjectsDropsTheOldOneAndDegradesTheFlagSetsThatListIt(t *testing.T) {
	t.Parallel()

	builder := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{})
	first := objs{
		"f1": flagsObj(
			1,
			"x",
		),
		"f2":      flagsObj(1, "z"),
		segObject: segObj(goodSegments),
		setsName:  withSegmentSources(t),
	}

	built := buildAndCommit(t, builder, content(1, first))
	require.NotNil(t, built.Runtime.Status.Objects[segObject])

	// one object goes and another one comes: the number of segments objects does not change
	swapped := objs{
		"f1": flagsObj(2, "x"), "f2": first["f2"], "other-people": segObj(goodSegments), setsName: first[setsName],
	}

	built = buildAndCommit(t, builder, content(2, swapped))

	assert.NotContains(
		t,
		built.Runtime.Status.Objects,
		segObject,
		"the object that the manifest no longer lists is dropped",
	)
	assert.Contains(t, built.Runtime.Status.Objects, "other-people")

	var unresolved []flagruntime.EntryProblem

	for _, entry := range built.Runtime.Status.Entries {
		if entry.Code == controlplane.CodeUnresolvedSource {
			unresolved = append(unresolved, entry)
		}
	}

	require.Len(t, unresolved, 1, "the flag set that lists the removed name is unresolved")
	assert.Contains(t, unresolved[0].Reason, `"people" is not an object of kind segments`)

	// it keeps the flags it had: the new value of f1 is not served to it
	flag := built.Runtime.FlagSets["a"].Flags["x"]
	require.NotNil(t, flag)
	assert.Contains(t, mustVariations(flag), "v", "the flag set keeps its last good flags")
	assert.EqualValues(t, 1, variationValue(flag), "the content of the last good generation, not the new f1")
	assert.EqualValues(
		t,
		1,
		variationValue(built.Runtime.FlagSets["b"].Flags["z"]),
		"the other flag set is not affected",
	)
}

func mustVariations(flag *flagdef.InternalFlag) map[string]*any { return flag.GetVariations() }

func variationValue(flag *flagdef.InternalFlag) any {
	return *flag.GetVariations()["v"]
}

// TestTheCheckOfTheCliPicksTheFlagsThatTheRelayServes keeps flagcheck.Winners (the effective flags of the reference
// check) and the merge of the relay together: for every flag key, the object that the check names is the one whose
// definition the relay serves.
func TestTheCheckOfTheCliPicksTheFlagsThatTheRelayServes(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		sources []string
	}{
		{name: "in order", sources: []string{"f1", "f2", "f3"}},
		{name: "reversed", sources: []string{"f3", "f2", "f1"}},
		{name: "one source", sources: []string{"f2"}},
	}

	// f1 defines x, y; f2 defines y, z; f3 defines z, w: each object has its own value, to tell the winner
	files := map[string]flagruntime.Object{
		"f1": flagsObj(1, "x", "y"), "f2": flagsObj(2, "y", "z"), "f3": flagsObj(3, "z", "w"),
	}
	values := map[string]int{"f1": 1, "f2": 2, "f3": 3}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			builder := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{})
			published := objs{
				setsName: setsObj(t, controlplane.FlagSet{Name: "s", Sources: tt.sources, APIKeys: []string{keyA}}),
			}
			maps.Copy(published, files)

			built := buildAndCommit(t, builder, content(1, published))

			var checked []flagcheck.FlagFile

			for _, name := range tt.sources {
				checked = append(checked, flagcheck.FlagFile{Name: name, Format: "yaml", Body: files[name].Bytes})
			}

			winners := flagcheck.Winners(checked)
			require.NotEmpty(t, winners)

			for key, object := range winners {
				served := built.Runtime.FlagSets["s"].Flags[key]
				require.NotNil(t, served, key)
				assert.EqualValues(
					t,
					values[object],
					variationValue(served),
					"the flag %s: the relay serves the object %s",
					key,
					object,
				)
			}

			assert.Len(t, built.Runtime.FlagSets["s"].Flags, len(winners))
		})
	}
}

const editedFlagYAML = `
edited-flag:
  variations: {on: true, off: false}
  metadata: {updatedBy: jane}
  targeting:
    - {name: members, query: 'targetingKey in segment("beta")', variation: on}
  defaultRule: {name: default, variation: off}
plain-edited-flag:
  variations: {on: true, off: false}
  metadata: {updatedBy: john}
  defaultRule: {name: default, variation: off}
`

// The notifiers read the editor of a flag in the change events: a new flag that uses segments is wrapped by the engine
// (it carries the signature of its segments), and the editor is still found, as for a flag that uses none.
func TestNotifierSeesTheEditorOfANewFlagThatUsesSegments(t *testing.T) {
	t.Parallel()

	harness := newRig(t, flagruntime.Hooks{})
	harness.start()

	harness.feed(content(1, objs{
		"f1":      obj(flagruntime.KindFlags, []byte(editedFlagYAML)),
		"f2":      flagsObj(1, "z"),
		segObject: segObj(docBetaUnused),
		setsName:  withSegmentSources(t),
	}))

	change := harness.nextChange()
	require.Equal(t, "a", change.FlagSet)

	tests := []struct {
		name       string
		flag       string
		wantEditor string
		wantSuffix string
	}{
		{name: "uses segments", flag: "edited-flag", wantEditor: "jane", wantSuffix: " by jane"},
		{name: "uses none", flag: "plain-edited-flag", wantEditor: "john", wantSuffix: " by john"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			added, ok := change.Diff.Added[tt.flag]
			require.True(t, ok)
			assert.Equal(t, tt.wantEditor, notifier.UpdatedBy(added))
			assert.Equal(t, tt.wantSuffix, notifier.UpdatedBySuffix(added))
		})
	}
}

// A change of the members of a segment is an update of the flags that use it: the notifiers describe it (no line, the
// flag itself did not change) instead of failing on the wrapped flags.
func TestNotifierDescribesAnUpdateOfAFlagWhoseSegmentChanged(t *testing.T) {
	t.Parallel()

	harness := newRig(t, flagruntime.Hooks{})
	harness.start()

	all := objs{
		"f1":      obj(flagruntime.KindFlags, []byte(editedFlagYAML)),
		"f2":      flagsObj(1, "z"),
		segObject: segObj(docBetaUnused),
		setsName:  withSegmentSources(t),
	}

	harness.feed(content(1, all))
	harness.nextChange()
	harness.nextChange()

	harness.feed(content(2, all.with(objs{segObject: segObj(docBetaTwo)})))

	change := harness.nextChange()
	update, ok := change.Diff.Updated["edited-flag"]
	require.True(t, ok)

	lines, err := notifier.DescribeChanges(update.Before, update.After)
	require.NoError(t, err)
	assert.Empty(t, lines)
	assert.Equal(t, "jane", notifier.UpdatedBy(update.After))
}

const docBetaThree = segHeader +
	"  - name: beta\n    members: [alice, bob, carol]\n  - name: unused\n    members: [x]\n"

// A segment source that is detached from a flag set, with the flag file unchanged, changes the evaluations of the
// flags that use the segment: they are reported as updated and the hashes of /v1/flag/change change.
func TestDetachingASegmentSourceIsAChangeOfTheFlagsThatUseIt(t *testing.T) {
	t.Parallel()

	harness := newRig(t, flagruntime.Hooks{})
	harness.start()

	all := objs{
		"f1":      obj(flagruntime.KindFlags, []byte(betaFlagYAML)),
		"f2":      flagsObj(1, "z"),
		segObject: segObj(docBetaUnused),
		setsName:  withSegmentSources(t),
	}

	first := harness.feed(content(1, all))
	for range first.Events {
		harness.nextChange()
	}

	before, err := harness.holder.Load().FlagSets["a"].Change()
	require.NoError(t, err)

	detached := setsObj(t,
		controlplane.FlagSet{Name: "a", Sources: src("f1"), APIKeys: []string{keyA}},
		fset("b", src("f2"), keyB),
	)

	second := harness.feed(content(2, all.with(objs{setsName: detached})))
	require.Equal(t, 1, second.Events, "only the flag set that lost its segments has a change")

	change := harness.nextChange()
	assert.Equal(t, "a", change.FlagSet)
	assert.ElementsMatch(t, []string{"beta-flag", "staff-flag"}, sortedKeys(change.Diff.Updated))
	assert.Empty(t, change.Diff.Added)
	assert.Empty(t, change.Diff.Deleted)

	after, err := harness.holder.Load().FlagSets["a"].Change()
	require.NoError(t, err)

	assert.NotEqual(t, before.Hash, after.Hash, "the hash of the flag set")
	assert.NotEqual(t, before.Flags["beta-flag"], after.Flags["beta-flag"], "the hash of a flag that used the segment")
}

// While the consumer is stalled, a membership change that is undone before it is read is no change, and one that
// stays is one update from the first state to the last.
func TestQueuedMembershipChangesCompose(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		third       string
		wantUpdated []string
		wantQueued  int
		wantNone    bool
	}{
		{name: "changed then restored is nothing", third: docBetaUnused, wantNone: true},
		{
			name: "changed then changed again is one update", third: docBetaThree, wantUpdated: []string{betaFlagName},
			wantQueued: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			harness := newRig(t, flagruntime.Hooks{}, flagruntime.WithChangeBuffer(1))
			harness.start()

			all := objs{
				"f1":      obj(flagruntime.KindFlags, []byte(betaFlagYAML)),
				"f2":      flagsObj(1, "z"),
				segObject: segObj(docBetaUnused),
				setsName:  withSegmentSources(t),
			}

			// the first generation fills the channel with the event of a; b stays pending
			harness.feed(content(1, all))
			harness.nextEmitted()

			harness.feed(content(2, all.with(objs{segObject: segObj(docBetaTwo)})))
			last := harness.feed(content(3, all.with(objs{segObject: segObj(tt.third)})))
			assert.Equal(t, tt.wantQueued, last.Events, "the flag sets that still wait with a change")

			wantEvents := 3
			if tt.wantNone {
				wantEvents = 2
			}

			events := drain(t, harness, wantEvents)

			var merged *flagruntime.Change

			for i := range events {
				if events[i].FlagSet == "a" && events[i].Generation > 1 {
					merged = &events[i]
				}
			}

			assertNoLeftOverChange(t, harness)

			if tt.wantNone {
				assert.Nil(t, merged, "a membership change that is undone has no event")

				return
			}

			require.NotNil(t, merged)
			assert.Equal(t, tt.wantUpdated, nilIfEmpty(sortedKeys(merged.Diff.Updated)))
		})
	}
}

// assertNoLeftOverChange stops the engine and reads its channel to the end: a change that was queued and never read
// is still in it, and fails the test.
func assertNoLeftOverChange(t *testing.T, harness *rig) {
	t.Helper()

	harness.stop()

	select {
	case extra, open := <-harness.eng.Changes():
		assert.False(t, open, "a change was left in the queue: %+v", extra)
	default:
		assert.Fail(t, "the channel of the engine is not closed after the engine stopped")
	}
}

// A flag that uses a segment is removed from its flag set and restored while the consumer is stalled: when the segment
// ends as it began the flag is the same, so there is no change; when its members ended otherwise it is one update.
func TestQueuedRemovalAndRestoreOfAFlagThatUsesSegments(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		final       string
		wantUpdated []string
		wantQueued  int
		wantNone    bool
	}{
		{name: "same members is nothing", final: docBetaUnused, wantNone: true},
		{name: "other members is one update", final: docBetaThree, wantUpdated: []string{betaFlagName}, wantQueued: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			harness := newRig(t, flagruntime.Hooks{}, flagruntime.WithChangeBuffer(1))
			harness.start()

			sets := func(sources ...string) flagruntime.Object {
				return setsObj(t,
					controlplane.FlagSet{
						Name: "a", Sources: sources, SegmentSources: []string{segObject}, APIKeys: []string{keyA},
					},
					fset("b", src("f2"), keyB),
				)
			}

			all := objs{
				"f1":      flagsObj(1, "x"),
				"f3":      obj(flagruntime.KindFlags, []byte(betaFlagYAML)),
				"f2":      flagsObj(1, "z"),
				segObject: segObj(docBetaUnused),
				setsName:  sets("f1", "f3"),
			}

			// the first generation fills the channel with the event of a; b stays pending
			harness.feed(content(1, all))
			harness.nextEmitted()

			harness.feed(content(2, all.with(objs{segObject: segObj(docBetaTwo)})))
			harness.feed(content(3, all.with(objs{segObject: segObj(docBetaTwo), setsName: sets("f1")})))
			last := harness.feed(content(4, all.with(objs{segObject: segObj(tt.final)})))
			assert.Equal(t, tt.wantQueued, last.Events, "the flag sets that still wait with a change")

			wantEvents := 3
			if tt.wantNone {
				wantEvents = 2
			}

			events := drain(t, harness, wantEvents)
			assertNoLeftOverChange(t, harness)

			var merged *flagruntime.Change

			for i := range events {
				if events[i].FlagSet == "a" && events[i].Generation > 1 {
					merged = &events[i]
				}
			}

			if tt.wantNone {
				assert.Nil(t, merged, "a flag that is back with its segments has no event")

				return
			}

			require.NotNil(t, merged)
			assert.Equal(t, tt.wantUpdated, nilIfEmpty(sortedKeys(merged.Diff.Updated)))
			assert.Empty(t, merged.Diff.Added)
			assert.Empty(t, merged.Diff.Deleted)
		})
	}
}

const (
	connNowhere     = "nowhere"
	policyFlagsYAML = `
member-flag:
  variations: {on: true, off: false}
  targeting:
    - {name: audience, query: 'targetingKey in segment("lenient")', variation: on}
  defaultRule: {name: default, variation: off}
match-flag:
  variations: {on: true, off: false}
  targeting:
    - {name: audience, query: 'targetingKey in segment("strict")', variation: on, onError: match}
  defaultRule: {name: default, variation: off}
negated-flag:
  variations: {on: true, off: false}
  targeting:
    - {name: outside, query: 'not (targetingKey in segment("keyed"))', variation: on}
  defaultRule: {name: default, variation: off}
`
	// lenient grants membership when a lookup cannot be answered, strict leaves it unknown (the rule decides).
	policySegments = segHeader +
		"  - name: lenient\n    connection: audiences\n    onError: member\n" +
		"  - name: strict\n    connection: audiences\n    onError: unknown\n" +
		"  - name: keyed\n    connection: audiences\n    onError: member\n    missingKey: unknown\n"
)

func policyRuntime(t *testing.T, connection string) *flagruntime.Runtime {
	t.Helper()

	stores := flagruntime.StoreTable{connAudiences: {Kind: kindRedis, Capabilities: bothStore()}}
	builder := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{SegmentStores: stores})
	doc := strings.ReplaceAll(policySegments, "connection: audiences", "connection: "+connection)

	return buildAndCommit(t, builder, content(1, objs{
		"f1":      obj(flagruntime.KindFlags, []byte(policyFlagsYAML)),
		segObject: segObj(doc),
		setsName: setsObj(t, controlplane.FlagSet{
			Name: "a", Sources: src("f1"), SegmentSources: []string{segObject}, APIKeys: []string{keyA},
		}),
	})).Runtime
}

// A rejected definition answers not a member, whatever its failure policy says, and a rule that says onError: match
// does not turn it into a match: it is a configuration error of this relay, and it never grants membership. The same
// definitions served by their connection keep their policy.
func TestARejectedDefinitionNeverGrantsMembership(t *testing.T) {
	t.Parallel()

	eval := flagruntime.NewEvaluator(newService(t), nil)

	tests := []struct {
		name       string
		connection string
		flag       string
		wantValue  bool
	}{
		{name: "rejected, definition onError member", connection: connNowhere, flag: "member-flag"},
		{name: "rejected, rule onError match", connection: connNowhere, flag: "match-flag"},
		{name: "rejected, negated clause", connection: connNowhere, flag: "negated-flag", wantValue: true},
		{name: "served, negated clause", connection: connAudiences, flag: "negated-flag"},
		{name: "served, definition onError member", connection: connAudiences, flag: "member-flag", wantValue: true},
		{name: "served, rule onError match", connection: connAudiences, flag: "match-flag", wantValue: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			set := policyRuntime(t, tt.connection).FlagSets["a"]

			got, err := eval.BoolVariationDetails(
				t.Context(),
				set,
				tt.flag,
				ffcontext.NewEvaluationContext("alice"),
				false,
			)
			require.NoError(t, err)
			assert.Equal(t, tt.wantValue, got.Value)
			assert.Equal(t, segment.StatusNotConfigured, got.SegmentStatus)
		})
	}
}

// Ten thousand rejected definitions are all counted and all answer not configured.
func TestManyRejectedDefinitionsAreAllCounted(t *testing.T) {
	t.Parallel()

	const total = 10_000

	var doc strings.Builder

	doc.WriteString(segHeader)

	for i := range total {
		doc.WriteString("  - name: seg-" + strconv.Itoa(i) + "\n    connection: nowhere\n")
	}

	stores := flagruntime.StoreTable{connAudiences: {Kind: kindRedis, Capabilities: bothStore()}}
	builder := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{SegmentStores: stores})
	built := buildAndCommit(t, builder, content(1, objs{
		"f1":      obj(flagruntime.KindFlags, []byte(betaFlagYAML)),
		segObject: segObj(doc.String()),
		setsName: setsObj(t, controlplane.FlagSet{
			Name: "a", Sources: src("f1"), SegmentSources: []string{segObject}, APIKeys: []string{keyA},
		}),
	}))

	status := built.Runtime.Status.FlagSets["a"]
	require.NotNil(t, status)
	require.NotNil(t, status.Segments)
	assert.Equal(t, flagruntime.SegmentCounts{
		Dynamic:             total,
		RejectedDefinitions: total,
		Unresolved:          2,
		UnresolvedNames:     []string{betaSegmentName, staffName},
	}, *status.Segments)
}

func BenchmarkBuildRejectedDefinitions(b *testing.B) {
	for _, total := range []int{1_000, 10_000} {
		var doc strings.Builder

		doc.WriteString(segHeader)

		for i := range total {
			doc.WriteString("  - name: seg-" + strconv.Itoa(i) + "\n    connection: nowhere\n")
		}

		stores := flagruntime.StoreTable{connAudiences: {Kind: kindRedis, Capabilities: bothStore()}}
		input := content(1, objs{
			"f1":      obj(flagruntime.KindFlags, []byte(betaFlagYAML)),
			segObject: segObj(doc.String()),
			setsName: setsObj(b, controlplane.FlagSet{
				Name: "a", Sources: src("f1"), SegmentSources: []string{segObject}, APIKeys: []string{keyA},
			}),
		})

		b.Run(strconv.Itoa(total), func(b *testing.B) {
			for b.Loop() {
				builder := flagruntime.NewBuilder(newService(b), flagruntime.BuilderOptions{SegmentStores: stores})

				_, err := builder.Build(b.Context(), input)
				require.NoError(b, err)
			}
		})
	}
}

// The rejection is applied over what the document says: a rejected definition keeps the failure policy and the missing
// key of a segment that was refused, whatever its own fields are, and a served one keeps its own.
func TestARejectedDefinitionOverridesItsDocument(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		connection     string
		wantOnError    segment.OnError
		wantMissingKey segment.MissingKey
	}{
		{
			name: "rejected", connection: connNowhere, wantOnError: segment.OnErrorNotMember,
			wantMissingKey: segment.MissingNotMember,
		},
		{
			name:           "served",
			connection:     connAudiences,
			wantOnError:    segment.OnErrorMember,
			wantMissingKey: segment.MissingUnknown,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			def, ok := policyRuntime(t, tt.connection).FlagSets["a"].SegmentCatalog().Lookup("keyed")

			require.True(t, ok)
			assert.Equal(t, tt.wantOnError, def.OnError)
			assert.Equal(t, tt.wantMissingKey, def.MissingKey)
		})
	}
}

// The lookups of an evaluation are one span when the relay exports traces: the connections, the number of lookups, the
// number unanswered and the result, and never a segment, an identifier or the text of an error.
func TestDynamicSegmentsLookupSpan(t *testing.T) {
	// the tracer provider is global: this test cannot run in parallel with the others that set it
	t.Setenv("SEMAPHORE_TEST_SERIAL", "tracer-provider")

	tests := []spanCase{
		{name: "answered", traced: true, wantSpans: 1, wantResult: "answered", wantStatus: codes.Unset},
		{
			name: "store down", traced: true, fail: errStoreDown, wantSpans: 1, wantResult: "failed",
			wantUnanswered: 1, wantStatus: codes.Error,
		},
		{name: "tracing off", traced: false, wantSpans: 0},
	}

	for i := range tests {
		checkSpan(t, &tests[i])
	}
}

type spanCase struct {
	fail           error
	name           string
	wantResult     string
	wantUnanswered int64
	wantSpans      int
	wantStatus     codes.Code
	traced         bool
}

func checkSpan(t *testing.T, tt *spanCase) {
	t.Helper()

	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	previous := otel.GetTracerProvider()

	otel.SetTracerProvider(provider)
	t.Cleanup(func() { otel.SetTracerProvider(previous) })

	source := segment.NewMemorySource(map[string][]string{audienceSegmentName: {memberAlice}})
	source.Fail(segment.OpContains, tt.fail)

	builder := viewBuilderWith(t, &flagruntime.SegmentEnv{Binder: &memBinder{source: source}, Traced: tt.traced})
	built, err := builder.Build(t.Context(), viewContent(t, lookupDoc))
	require.NoError(t, err, tt.name)

	builder.Commit(built)

	eval := flagruntime.NewEvaluator(newService(t), nil)
	_, err = eval.BoolVariationDetails(t.Context(),
		built.Runtime.FlagSets["a"], "audience-flag", ffcontext.NewEvaluationContext(memberAlice), false)
	require.NoError(t, err, tt.name)

	spans := recorder.Ended()
	require.Len(t, spans, tt.wantSpans, tt.name)

	if tt.wantSpans == 0 {
		return
	}

	assert.Equal(t, "segmentLookups", spans[0].Name(), tt.name)
	assert.Equal(t, tt.wantStatus, spans[0].Status().Code, tt.name)

	got := map[string]attribute.Value{}
	for _, kv := range spans[0].Attributes() {
		got[string(kv.Key)] = kv.Value
	}

	assert.Len(t, got, 4, tt.name)
	assert.Equal(t, []string{connAudiences}, got["semaphore.segment.connections"].AsStringSlice(), tt.name)
	assert.Equal(t, int64(1), got["semaphore.segment.lookups"].AsInt64(), tt.name)
	assert.Equal(t, tt.wantUnanswered, got["semaphore.segment.unanswered"].AsInt64(), tt.name)
	assert.Equal(t, tt.wantResult, got["semaphore.segment.result"].AsString(), tt.name)

	for _, kv := range spans[0].Attributes() {
		assert.NotContains(t, kv.Value.String(), memberAlice, "no identifier in a span")
	}
}

// A segment whose breaker opened after failed calls is counted for its connection; the others are not.
func TestSegmentBindingsCountOpenBreakers(t *testing.T) {
	t.Parallel()

	failures := 1
	source := segment.NewMemorySource(map[string][]string{audienceSegmentName: {memberAlice}})
	source.Fail(segment.OpContains, errStoreDown)

	builder := viewBuilderWith(t, &flagruntime.SegmentEnv{
		Binder:   &memBinder{source: source},
		Resolver: &bootstrap.SegmentResolver{Default: bootstrap.SegmentTuning{BreakerFailures: &failures}},
	})
	built, err := builder.Build(t.Context(), viewContent(t, lookupDoc))
	require.NoError(t, err)

	builder.Commit(built)

	assert.Equal(
		t,
		[]flagruntime.ConnectionBreakers{{Connection: connAudiences}},
		built.Runtime.SegmentBindings().Breakers,
	)

	eval := flagruntime.NewEvaluator(newService(t), nil)
	_, err = eval.BoolVariationDetails(t.Context(),
		built.Runtime.FlagSets["a"], "audience-flag", ffcontext.NewEvaluationContext(memberAlice), false)
	require.NoError(t, err)

	assert.Equal(
		t,
		[]flagruntime.ConnectionBreakers{
			{Connection: connAudiences, Open: 1},
		},
		built.Runtime.SegmentBindings().Breakers,
	)
}

// The runtime names the dynamic segments that it serves, sorted and distinct; a flag set with none names nothing.
func TestRuntimeDynamicSegmentNames(t *testing.T) {
	t.Parallel()

	source := segment.NewMemorySource(map[string][]string{audienceSegmentName: {memberAlice}})
	builder := viewBuilder(t, &memBinder{source: source})
	built, err := builder.Build(t.Context(), viewContent(t, lookupDoc))
	require.NoError(t, err)

	builder.Commit(built)

	assert.Equal(t, []string{audienceSegmentName}, built.Runtime.DynamicSegmentNames())
	assert.Empty(t, flagruntime.NewHolder().Load().DynamicSegmentNames())
}

// staffName is a segment that the flags of several fixtures use and no document of them defines.
const staffName = "staff"
