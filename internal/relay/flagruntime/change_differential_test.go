package flagruntime_test

import (
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
)

const diffFlagsYAML = `
# the flags of the differential test
alpha:
  variations:
    on: true
    off: false
  defaultRule:
    variation: on
bravo:
  variations:
    on: true
    off: false
  targeting:
    - name: users
      query: key eq "u1"
      variation: on
  defaultRule:
    variation: off
charlie:
  variations:
    on: true
    off: false
  metadata:
    owner: team-a
  defaultRule:
    variation: on
delta:
  variations:
    on: true
    off: false
  defaultRule:
    variation: off
beta-flag:
  variations:
    on: true
    off: false
  targeting:
    - name: members
      query: targetingKey in segment("beta")
      variation: on
  defaultRule:
    variation: off
staff-flag:
  variations:
    on: true
    off: false
  targeting:
    - name: staff
      query: targetingKey in segment("staff")
      variation: on
  defaultRule:
    variation: off
`

const diffSegmentsYAML = segHeader +
	"  - name: beta\n    members: [alice]\n" +
	"  - name: staff\n    members: [sam]\n" +
	"  - name: unused\n    members: [x]\n"

// observedChange is what a reload told the clients: one text per event of a rebuilt flag set ("a +added -deleted
// ~updated"), and which flags changed hash in the flag set a (the flag change endpoint compares those hashes).
type observedChange struct {
	events        []string
	hashesChanged []string
	tableChanged  bool
}

func describeEvent(change flagruntime.Change) string {
	var out strings.Builder

	out.WriteString(change.FlagSet)

	for _, mark := range []struct {
		sign string
		keys []string
	}{
		{"+", sortedKeys(change.Diff.Added)},
		{"-", sortedKeys(change.Diff.Deleted)},
		{"~", sortedKeys(change.Diff.Updated)},
	} {
		for _, key := range mark.keys {
			out.WriteString(" " + mark.sign + key)
		}
	}

	return out.String()
}

// TestEngineReload_DifferentialChangedSets applies one kind of edit at a time to a set of flag files and pins the
// exact set of flags that the reload reports as changed (the events and the hashes of the flag change endpoint).
// The expectations are what origin/main reports for the same edits: the test passes unchanged on both trees.
func TestEngineReload_DifferentialChangedSets(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		flags    string
		segments string
		want     observedChange
	}{
		{name: "nothing", flags: diffFlagsYAML, segments: diffSegmentsYAML},
		{
			name:     "a value",
			flags:    edit(t, "variation: on\nbravo:", "variation: off\nbravo:"),
			segments: diffSegmentsYAML,
			want:     changed("a ~alpha", "alpha"),
		},
		{
			name:     "a rule",
			flags:    edit(t, `key eq "u1"`, `key eq "u2"`),
			segments: diffSegmentsYAML,
			want:     changed("a ~bravo", "bravo"),
		},
		{name: "the order of the keys of a flag", flags: swappedKeys(t), segments: diffSegmentsYAML},
		{name: "the order of the flags", flags: reorderedFlags(t), segments: diffSegmentsYAML},
		{
			name:     "whitespace only",
			flags:    edit(t, "alpha:\n  variations:", "alpha:\n\n  variations:   "),
			segments: diffSegmentsYAML,
		},
		{
			name:     "a comment only",
			flags:    edit(t, "bravo:\n", "# a comment\nbravo:  # another\n"),
			segments: diffSegmentsYAML,
		},
		{
			name:     "a flag added",
			flags:    diffFlagsYAML + "echo:\n  variations:\n    on: true\n  defaultRule:\n    variation: on\n",
			segments: diffSegmentsYAML,
			want:     changed("a +echo", "echo"),
		},
		{
			name:     "a flag removed",
			flags:    edit(t, deltaBlock, ""),
			segments: diffSegmentsYAML,
			want:     changed("a -delta", "delta"),
		},
		{
			name:     "a flag renamed",
			flags:    edit(t, "delta:\n", "delta2:\n"),
			segments: diffSegmentsYAML,
			want:     changed("a +delta2 -delta", "delta", "delta2"),
		},
		{
			name:     "metadata only",
			flags:    edit(t, "owner: team-a", "owner: team-b"),
			segments: diffSegmentsYAML,
			want:     changed("a ~charlie", "charlie"),
		},
		{
			name:     "a segment that a rule names gets a member",
			flags:    diffFlagsYAML,
			segments: strings.Replace(diffSegmentsYAML, "[alice]", "[alice, bob]", 1),
			want:     changed("a ~beta-flag", "beta-flag"),
		},
		{
			name:     "the segment of another flag gets a member",
			flags:    diffFlagsYAML,
			segments: strings.Replace(diffSegmentsYAML, "[sam]", "[sam, sue]", 1),
			want:     changed("a ~staff-flag", "staff-flag"),
		},
		{
			name:     "a segment that no rule names gets a member",
			flags:    diffFlagsYAML,
			segments: strings.Replace(diffSegmentsYAML, "[x]", "[x, y]", 1),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, reloadWith(t, tt.flags, tt.segments))
		})
	}
}

const deltaBlock = `delta:
  variations:
    on: true
    off: false
  defaultRule:
    variation: off
`

// changed is the observation of an edit that one event announces, with the flags whose hash moved.
func changed(event string, hashes ...string) observedChange {
	return observedChange{events: []string{event}, hashesChanged: hashes, tableChanged: true}
}

// swappedKeys writes the keys of the flag alpha in another order.
func swappedKeys(t *testing.T) string {
	t.Helper()

	return edit(
		t,
		"  variations:\n    on: true\n    off: false\n  defaultRule:\n    variation: on\nbravo",
		"  defaultRule:\n    variation: on\n  variations:\n    on: true\n    off: false\nbravo",
	)
}

// edit replaces the one place of the flags file that old names, and fails when there is none.
func edit(t *testing.T, old, replacement string) string {
	t.Helper()

	require.Equal(t, 1, strings.Count(diffFlagsYAML, old), "the edit must name one place: %q", old)

	return strings.Replace(diffFlagsYAML, old, replacement, 1)
}

// reorderedFlags is the flags file with the flag delta written first.
func reorderedFlags(t *testing.T) string {
	t.Helper()

	return strings.Replace(edit(t, deltaBlock, ""), "\nalpha:", "\n"+deltaBlock+"alpha:", 1)
}

func reloadWith(t *testing.T, flags, segments string) observedChange {
	t.Helper()

	harness := newRig(t, flagruntime.Hooks{})
	harness.start()

	objects := func(flagsText, segmentsText string) objs {
		return objs{
			"f1":      obj(flagruntime.KindFlags, []byte(flagsText)),
			"f2":      flagsObj(1, "z"),
			segObject: segObj(segmentsText),
			setsName:  withSegmentSources(t),
		}
	}

	first := harness.feed(content(1, objects(diffFlagsYAML, diffSegmentsYAML)))
	for range first.Events {
		harness.nextChange()
	}

	before, err := harness.holder.Load().FlagSets["a"].Change()
	require.NoError(t, err)

	res := harness.feed(content(2, objects(flags, segments)))

	var out observedChange

	for range res.Events {
		change := harness.nextChange()
		out.events = append(out.events, describeEvent(change))
	}

	slices.Sort(out.events)

	after, err := harness.holder.Load().FlagSets["a"].Change()
	require.NoError(t, err)

	out.tableChanged = before.Hash != after.Hash

	for _, key := range sortedKeys(after.Flags) {
		if before.Flags[key] != after.Flags[key] {
			out.hashesChanged = append(out.hashesChanged, key)
		}
	}

	for key := range maps.Keys(before.Flags) {
		if _, ok := after.Flags[key]; !ok {
			out.hashesChanged = append(out.hashesChanged, key)
		}
	}

	slices.Sort(out.hashesChanged)

	return out
}

// TestEngineReload_PinnedSegmentSignatureHashes pins the hashes that origin/main computes for a flag set whose flags
// use segments: the hash of such a flag carries a signature of its segments, and the table hash carries the signatures
// of all of them. Run on both trees, the same numbers come out.
func TestEngineReload_PinnedSegmentSignatureHashes(t *testing.T) {
	t.Parallel()

	harness := newRig(t, flagruntime.Hooks{})
	harness.start()

	first := harness.feed(content(1, objs{
		"f1":      obj(flagruntime.KindFlags, []byte(diffFlagsYAML)),
		"f2":      flagsObj(1, "z"),
		segObject: segObj(diffSegmentsYAML),
		setsName:  withSegmentSources(t),
	}))
	for range first.Events {
		harness.nextChange()
	}

	change, err := harness.holder.Load().FlagSets["a"].Change()
	require.NoError(t, err)

	assert.Equal(t, uint32(790299395), change.Hash)
	assert.Equal(t, map[string]uint32{
		"alpha":      0x4315ec6b,
		"beta-flag":  0x0f830095,
		"bravo":      0x0bd7e49a,
		"charlie":    0x1247b2ce,
		"delta":      0xdfd3cb9f,
		"staff-flag": 0xd9fb3e76,
	}, change.Flags)
}
