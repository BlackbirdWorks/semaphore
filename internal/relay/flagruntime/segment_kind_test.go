package flagruntime_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
)

const (
	kindSetName   = "a"
	kindFlagName  = "kind-flag"
	kindFlagsYAML = `
only-static:
  variations: {on: true, off: false}
  targeting:
    - {name: s, query: 'targetingKey in segment("beta")', variation: on}
  defaultRule: {name: default, variation: off}
only-snapshot:
  variations: {on: true, off: false}
  targeting:
    - {name: s, query: 'targetingKey in segment("snap")', variation: on}
  defaultRule: {name: default, variation: off}
only-lookup:
  variations: {on: true, off: false}
  targeting:
    - {name: s, query: 'targetingKey in segment("look")', variation: on}
  defaultRule: {name: default, variation: off}
snapshot-then-lookup:
  variations: {on: true, off: false}
  targeting:
    - {name: s, query: 'targetingKey in segment("snap") or targetingKey in segment("look")', variation: on}
  defaultRule: {name: default, variation: off}
lookup-then-snapshot:
  variations: {on: true, off: false}
  targeting:
    - {name: s, query: 'targetingKey in segment("look") or targetingKey in segment("snap")', variation: on}
  defaultRule: {name: default, variation: off}
static-and-snapshot:
  variations: {on: true, off: false}
  targeting:
    - {name: s, query: 'targetingKey in segment("beta") or targetingKey in segment("snap")', variation: on}
  defaultRule: {name: default, variation: off}
static-and-lookup:
  variations: {on: true, off: false}
  targeting:
    - {name: s, query: 'targetingKey in segment("look") or targetingKey in segment("beta")', variation: on}
  defaultRule: {name: default, variation: off}
undefined-and-snapshot:
  variations: {on: true, off: false}
  targeting:
    - {name: s, query: 'targetingKey in segment("ghost") or targetingKey in segment("snap")', variation: on}
  defaultRule: {name: default, variation: off}
undefined-only:
  variations: {on: true, off: false}
  targeting:
    - {name: s, query: 'targetingKey in segment("ghost")', variation: on}
  defaultRule: {name: default, variation: off}
no-segment:
  variations: {on: true, off: false}
  defaultRule: {name: default, variation: off}
`
	kindSegmentsYAML = segHeader + "  - name: beta\n    members: [alice]\n" +
		"  - name: snap\n    connection: audiences\n    mode: snapshot\n" +
		"  - name: look\n    connection: audiences\n    mode: lookup\n"
	kindFlagYAML = "kind-flag:\n  variations: {on: true, off: false}\n  targeting:\n" +
		"    - {name: s, query: 'targetingKey in segment(\"audience\")', variation: on}\n" +
		"  defaultRule: {name: default, variation: off}\n"
	kindModeSnapshot = string(segment.ModeSnapshot)
	kindModeLookup   = string(segment.ModeLookup)
)

// kindSegments is a segments document whose segment audience has the mode.
func kindSegments(mode string) string {
	return segHeader + "  - name: audience\n    connection: audiences\n    mode: " + mode + "\n"
}

// kindRuntime is a runtime of one flag set with the flags and the segments.
func kindRuntime(t *testing.T, flags, segments string) *flagruntime.Runtime {
	t.Helper()

	builder := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{})

	return buildAndCommit(t, builder, content(1, objs{
		"f1":      obj(flagruntime.KindFlags, []byte(flags)),
		segObject: segObj(segments),
		setsName: setsObj(t, flagspec.FlagSet{
			Name: kindSetName, Sources: src("f1"), SegmentSources: []string{segObject}, APIKeys: []string{keyA},
		}),
	})).Runtime
}

// SegmentKind of a flag is the most demanding kind of the segments its rules name: lookup, then snapshot, then
// generic, whatever the order of the names. A static set and a name no source defines add nothing.
func TestFlagSet_SegmentKind(t *testing.T) {
	t.Parallel()

	set := kindRuntime(t, kindFlagsYAML, kindSegmentsYAML).FlagSets[kindSetName]

	tests := []struct {
		flag string
		want flagdef.SegmentKind
	}{
		{flag: "only-static", want: flagdef.SegmentKindGeneric},
		{flag: "only-snapshot", want: flagdef.SegmentKindSnapshot},
		{flag: "only-lookup", want: flagdef.SegmentKindLookup},
		{flag: "snapshot-then-lookup", want: flagdef.SegmentKindLookup},
		{flag: "lookup-then-snapshot", want: flagdef.SegmentKindLookup},
		{flag: "static-and-snapshot", want: flagdef.SegmentKindSnapshot},
		{flag: "static-and-lookup", want: flagdef.SegmentKindLookup},
		{flag: "undefined-and-snapshot", want: flagdef.SegmentKindSnapshot},
		{flag: "undefined-only", want: flagdef.SegmentKindGeneric},
		{flag: "no-segment", want: flagdef.SegmentKindGeneric},
		{flag: "not-a-flag", want: flagdef.SegmentKindGeneric},
	}

	for _, tt := range tests {
		t.Run(tt.flag, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, set.SegmentKind(tt.flag))
		})
	}

	var none *flagruntime.FlagSet

	assert.Equal(t, flagdef.SegmentKindGeneric, none.SegmentKind("only-lookup"), "no flag set")
}

// The configuration tag follows the kind of the segments of a flag: the same flag with the same segment name, whose
// mode changes from snapshot to lookup, is served with another reason and so with another tag.
func TestEvaluator_ConfigTagFollowsTheSegmentKind(t *testing.T) {
	t.Parallel()

	snapshot := kindRuntime(t, kindFlagYAML, kindSegments(kindModeSnapshot))
	snapshotAgain := kindRuntime(t, kindFlagYAML, kindSegments(kindModeSnapshot))
	lookup := kindRuntime(t, kindFlagYAML, kindSegments(kindModeLookup))
	eval := flagruntime.NewEvaluator(newService(t), nil)
	keys := []string{kindFlagName}

	tests := []struct {
		name      string
		left      *flagruntime.Runtime
		right     *flagruntime.Runtime
		listed    []string
		wantEqual bool
	}{
		{name: "the kind did not change", left: snapshot, right: snapshotAgain, listed: keys, wantEqual: true},
		{name: "snapshot to lookup, listed", left: snapshot, right: lookup, listed: keys},
		{name: "snapshot to lookup, every flag", left: snapshot, right: lookup},
		{name: "lookup to snapshot, listed", left: lookup, right: snapshot, listed: keys},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			left, leftOK := eval.ConfigTag(tt.left.FlagSets[kindSetName], tt.listed)
			right, rightOK := eval.ConfigTag(tt.right.FlagSets[kindSetName], tt.listed)

			require.True(t, leftOK)
			require.True(t, rightOK)
			assert.Equal(t, tt.wantEqual, left == right)
		})
	}
}

// A reload that changes the mode of a segment from snapshot to lookup is a change of the flags that use it, and the
// notice shows the refused form with the reason of the new kind.
func TestEngine_ReloadShowsTheNewSegmentKind(t *testing.T) {
	t.Parallel()

	feed := func(gen uint64, segments string) *flagruntime.Content {
		return content(gen, objs{
			"f":       obj(flagruntime.KindFlags, []byte(kindFlagYAML)),
			segObject: segObj(segments),
			setsName: setsObj(t, flagspec.FlagSet{
				Name: kindSetName, Sources: src("f"), SegmentSources: []string{segObject}, APIKeys: []string{keyA},
			}),
		})
	}

	r := newRig(t, flagruntime.Hooks{})
	r.start()

	r.feed(feed(1, kindSegments(kindModeSnapshot)))
	require.Equal(t, kindSetName, r.nextChange().FlagSet)

	r.feed(feed(2, kindSegments(kindModeLookup)))

	update, ok := r.nextChange().Diff.Updated[kindFlagName]
	require.True(t, ok, "the segment is another one: the flag is updated")

	sides := []struct {
		name       string
		side       flagdef.Flag
		wantReason string
	}{
		{name: "before the reload", side: update.Before, wantReason: flagdef.SnapshotSegmentRefusal},
		{name: "after the reload", side: update.After, wantReason: flagdef.LookupSegmentRefusal},
	}

	for _, tt := range sides {
		shown, refused := tt.side.InProcessForm()
		require.True(t, refused, tt.name)
		require.NotNil(t, shown.Metadata, tt.name)
		assert.Equal(t, tt.wantReason, (*shown.Metadata)[flagdef.MetadataInProcessRefused], tt.name)
	}
}

// The notice of a step that falls due shows the refused form with the reason of the kind of the segments of the flag.
func TestEngine_ScheduleTick_ShowsTheSegmentKind(t *testing.T) {
	t.Parallel()

	const flags = `
kind-flag:
  variations: {a: 1, b: 2}
  targeting:
    - {name: members, query: 'targetingKey in segment("audience")', variation: a}
  defaultRule: {variation: a}
  scheduledRollout:
    - date: 2030-01-01T12:00:00Z
      defaultRule: {variation: b}
`

	tests := []struct {
		name       string
		mode       string
		wantReason string
	}{
		{name: kindModeSnapshot, mode: kindModeSnapshot, wantReason: flagdef.SnapshotSegmentRefusal},
		{name: kindModeLookup, mode: kindModeLookup, wantReason: flagdef.LookupSegmentRefusal},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			r := newRig(t, flagruntime.Hooks{})
			r.start()

			r.feed(content(1, objs{
				"f":       obj(flagruntime.KindFlags, []byte(flags)),
				segObject: segObj(kindSegments(tt.mode)),
				setsName: setsObj(t, flagspec.FlagSet{
					Name: kindSetName, Sources: src("f"), SegmentSources: []string{segObject}, APIKeys: []string{keyA},
				}),
			}))
			require.Equal(t, kindSetName, r.nextChange().FlagSet)
			require.Zero(t, r.eng.ScheduleTick(at(10, 0)))
			require.Equal(t, 1, r.eng.ScheduleTick(at(12, 0)))

			update, ok := r.nextChange().Diff.Updated[kindFlagName]
			require.True(t, ok, "the step is a change of the flag")

			for _, side := range []flagdef.Flag{update.Before, update.After} {
				shown, refused := side.InProcessForm()
				require.True(t, refused)
				require.NotNil(t, shown.Metadata)
				assert.Equal(t, tt.wantReason, (*shown.Metadata)[flagdef.MetadataInProcessRefused])
			}
		})
	}
}
