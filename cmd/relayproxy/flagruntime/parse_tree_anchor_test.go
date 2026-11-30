package flagruntime_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/controlplane"
)

// anchorSlots are the places of the flag below that the cases give an anchor, or take one away.
type anchorSlots struct {
	start, step, name, num, vmap, seq string
}

func ptr(s anchorSlots) *anchorSlots { return &s }

func plainSlots() anchorSlots {
	return anchorSlots{
		start: `"2030-01-01T00:00:00Z"`,
		step:  `"2031-01-01T00:00:00Z"`,
		name:  "plain",
		num:   "1",
		vmap:  "{n: 1}",
		seq:   "[1, 2]",
	}
}

// anchorText writes flag a with the slots, and an untouched flag b. The flag has an unknown field, so that a check of
// the file that fails (an anchored time) shows as unknown fields that are not reported.
func anchorText(s *anchorSlots) string {
	return strings.NewReplacer(
		"START", s.start, "STEP", s.step, "NAME", s.name, "NUM", s.num, "VMAP", s.vmap, "SEQ", s.seq,
	).Replace(`a:
  variations:
    v: VMAP
    w: {n: 0}
  defaultRule: {name: NAME, variation: v}
  scheduledRollout:
    - date: STEP
      defaultRule: {variation: w}
  experimentation:
    start: START
    end: "2030-02-01T00:00:00Z"
  bogus: NUM
  bogusList: SEQ
`) + treeFlag("b", 2, "")
}

// TestBuilder_Build_ReusedFlagsAnchors changes nothing in a flag but the anchor of one node (no alias anywhere, so the
// file is read flag by flag) and checks that the build after the earlier generation answers as a build with no earlier
// generation, and as the readers of the flag file the relay used before: an anchor can change what a check says (an
// anchored time is not a timestamp), so a flag with another anchor is not a flag taken over.
func TestBuilder_Build_ReusedFlagsAnchors(t *testing.T) {
	t.Parallel()

	with := func(edit func(*anchorSlots)) string {
		s := plainSlots()
		edit(&s)

		return anchorText(&s)
	}

	plain := anchorText(ptr(plainSlots()))
	anchoredStart := with(func(s *anchorSlots) { s.start = `&when "2030-01-01T00:00:00Z"` })
	anchoredStep := with(func(s *anchorSlots) { s.step = `&when "2031-01-01T00:00:00Z"` })

	tests := []struct {
		name   string
		before string
		after  string
	}{
		{"anchor added to the experimentation time", plain, anchoredStart},
		{"anchor added to a scheduled step time", plain, anchoredStep},
		{"anchor added to a plain string", plain, with(func(s *anchorSlots) { s.name = "&n plain" })},
		{"anchor added to a number", plain, with(func(s *anchorSlots) { s.num = "&n 1" })},
		{"anchor added to a mapping", plain, with(func(s *anchorSlots) { s.vmap = "&m {n: 1}" })},
		{"anchor added to a sequence", plain, with(func(s *anchorSlots) { s.seq = "&s [1, 2]" })},
		{"anchor removed from the experimentation time", anchoredStart, plain},
		{"anchor removed from a scheduled step time", anchoredStep, plain},
		{
			"anchor removed from a mapping",
			with(func(s *anchorSlots) { s.vmap = "&m {n: 1}" }), plain,
		},
		{
			"anchor renamed",
			anchoredStart,
			with(func(s *anchorSlots) { s.start = `&other "2030-01-01T00:00:00Z"` }),
		},
		{
			"anchor on the time kept, another flag edited",
			anchoredStart,
			strings.Replace(anchoredStart, "b:\n  variations:\n    v: 2", "b:\n  variations:\n    v: 3", 1),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			built := treeBuild(t, controlplane.FormatYAML, tt.before, tt.after)
			fresh := treeBuild(t, controlplane.FormatYAML, tt.after)

			got, want := answerOf(t, built), answerOf(t, fresh)

			assert.Equal(t, want.flags, got.flags, "the flags of a first build")
			assert.Equal(t, want.status, got.status, "the status of a first build")
			assert.Equal(
				t,
				fresh.Runtime.Status.Objects[treeFlagsName].EncodedBytes,
				built.Runtime.Status.Objects[treeFlagsName].EncodedBytes,
				"the stored encodings",
			)
			assert.Equal(
				t,
				referenceUnknown(t, controlplane.FormatYAML, tt.after),
				got.status.UnknownFieldPaths,
				"the format reader",
			)

			wantReused := 1 // flag b; flag a has a new text
			if strings.Contains(tt.name, "another flag") {
				wantReused = 1 // a is the same text, b is the one edited
			}

			assert.Equal(t, wantReused, built.Stats.FlagsReused, "flags taken over")
		})
	}
}
