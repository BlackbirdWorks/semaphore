package flagruntime_test

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"runtime"
	"strings"
	"testing"
	"weak"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/modules/core/dto"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

const (
	treeUnknownA  = "a.bogus"
	treeDecode    = "decode"
	treeFlagsName = "f"
	treeSetName   = "s"
)

// treeAnswer is what a build says about the flags object: its status (without the time) and the flags it serves.
type treeAnswer struct {
	flags map[string]string
	// typed are the flags themselves, compared with their types: the JSON text above cannot tell a time from a string in
	// a place that holds any.
	typed  map[string]*flagdef.InternalFlag
	status flagruntime.ObjectStatus
}

// anchorSlots are the places of the flag below that the cases give an anchor, or take one away.
type anchorSlots struct {
	start, step, name, num, vmap, seq string
}

// treeFlag writes one flag of the shape the tests below change: a value, and optional lines (already indented).
func treeFlag(name string, value int, extra string) string {
	return fmt.Sprintf(
		"%s:\n  variations:\n    v: %d\n    w: 0\n  defaultRule:\n    variation: v\n%s",
		name,
		value,
		extra,
	)
}

// treeContent is a generation whose one flags object holds text, served by one flag set.
func treeContent(t *testing.T, gen uint64, format, text string) *flagruntime.Content {
	t.Helper()

	object := obj(flagruntime.KindFlags, []byte(text))
	object.Format = format

	return content(gen, objs{
		treeFlagsName: object,
		setsName:      setsObj(t, fset(treeSetName, src(treeFlagsName), keyA)),
	})
}

// treeBuild builds the texts one after the other with one builder, committing each, and returns the last candidate.
func treeBuild(t *testing.T, format string, texts ...string) *flagruntime.Built {
	t.Helper()

	builder := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{})

	var built *flagruntime.Built

	for i, text := range texts {
		var err error

		built, err = builder.Build(context.Background(), treeContent(t, uint64(i+1), format, text))
		require.NoError(t, err)

		builder.Commit(built)
	}

	return built
}

func answerOf(t *testing.T, built *flagruntime.Built) treeAnswer {
	t.Helper()

	status := *built.Runtime.Status.Objects[treeFlagsName]
	status.Since = status.Since.UTC().Truncate(0)
	status.EncodedBytes = 0

	flags := map[string]string{}
	typed := map[string]*flagdef.InternalFlag{}

	if set := built.Runtime.FlagSets[treeSetName]; set != nil {
		for name, flag := range set.Flags {
			typed[name] = flag

			data, err := json.Marshal(flag, jsonkit.Wire())
			require.NoError(t, err)

			flags[name] = string(data)
		}
	}

	return treeAnswer{status: status, flags: flags, typed: typed}
}

// TestBuilder_Build_ReusedFlags reads a flags object after another one of the same name, and checks three things for
// each pair of texts: the flags taken over (the work counter), that the answer equals the one of a builder that read
// the text with no earlier generation (so that reuse changes nothing a client can see), and that the answer equals the
// readers of the flag file that the relay used before: the error of the engine parser and the unknown fields of the
// format reader.
func TestBuilder_Build_ReusedFlags(t *testing.T) {
	t.Parallel()

	three := treeFlag("a", 1, "") + treeFlag("b", 2, "") + treeFlag("c", 3, "")

	tests := []struct {
		name            string
		format          string
		before          string
		after           string
		wantReason      string // text of the decode error, empty for a file that decodes
		wantUnknown     []string
		wantFlags       []string
		wantReused      int
		wantRejected    int
		sameAsFreshOnly bool // the answer is not compared with a first build (a kept flag differs)
	}{
		{
			name: "one flag changes", before: three,
			after:      treeFlag("a", 1, "") + treeFlag("b", 9, "") + treeFlag("c", 3, ""),
			wantFlags:  []string{"a", "b", "c"},
			wantReused: 2,
		},
		{
			name: "one flag is added", before: three, after: three + treeFlag("d", 4, ""),
			wantFlags:  []string{"a", "b", "c", "d"},
			wantReused: 3,
		},
		{
			name: "one flag is removed", before: three, after: treeFlag("a", 1, "") + treeFlag("c", 3, ""),
			wantFlags:  []string{"a", "c"},
			wantReused: 2,
		},
		{
			name: "order and comments change, no flag does", before: three,
			after:      "# a comment\n" + treeFlag("c", 3, "") + "\n\n" + treeFlag("a", 1, "") + treeFlag("b", 2, ""),
			wantFlags:  []string{"a", "b", "c"},
			wantReused: 3,
		},
		{
			name:   "a flag is written another way: it is read again",
			before: three,
			after: treeFlag(
				"a",
				1,
				"",
			) + strings.Replace(
				treeFlag("b", 2, ""),
				"variation: v",
				"variation: 'v'",
				1,
			) + treeFlag(
				"c",
				3,
				"",
			),
			wantFlags:  []string{"a", "b", "c"},
			wantReused: 2,
		},
		{
			name:        "an unknown field of a flag that did not change is still reported",
			before:      treeFlag("a", 1, "  bogus: 1\n") + treeFlag("b", 2, ""),
			after:       treeFlag("a", 1, "  bogus: 1\n") + treeFlag("b", 5, ""),
			wantUnknown: []string{treeUnknownA},
			wantFlags:   []string{"a", "b"},
			wantReused:  1,
		},
		{
			name:        "an unknown field of a flag that changed is reported",
			before:      treeFlag("a", 1, "") + treeFlag("b", 2, ""),
			after:       treeFlag("a", 1, "  bogus: 1\n") + treeFlag("b", 2, "  other: {x: 1}\n"),
			wantUnknown: []string{"a.bogus", "b.other"},
			wantFlags:   []string{"a", "b"},
			wantReused:  0,
		},
		{
			name:       "an unknown field that is removed is not reported any more",
			before:     treeFlag("a", 1, "  bogus: 1\n") + treeFlag("b", 2, ""),
			after:      treeFlag("a", 1, "") + treeFlag("b", 2, ""),
			wantFlags:  []string{"a", "b"},
			wantReused: 1,
		},
		{
			name: "a flag that is rejected is read again", before: three + badYAMLFlag("y"),
			after:        "# edited\n" + three + badYAMLFlag("y"),
			wantFlags:    []string{"a", "b", "c"},
			wantReused:   3,
			wantRejected: 1,
		},
		{
			name: "a flag that becomes invalid is rejected, the others stay", before: three,
			after:           treeFlag("a", 1, "") + badYAMLFlag("b") + treeFlag("c", 3, ""),
			wantFlags:       []string{"a", "b", "c"},
			wantReused:      2,
			wantRejected:    1,
			sameAsFreshOnly: true,
		},
		{
			name:   "a type error in a changed flag gives the message of the whole file",
			before: three,
			after: treeFlag(
				"a",
				1,
				"",
			) + "b:\n  variations: [1, 2]\n  defaultRule:\n    variation: v\n" + treeFlag(
				"c",
				3,
				"",
			),
			wantFlags:       []string{"a", "b", "c"}, // the last good content is kept
			wantReason:      treeDecode,
			sameAsFreshOnly: true,
		},
		{
			name: "a merge key is read as a whole", before: three,
			after:      "base: &base\n  variations: {v: 1}\n  defaultRule: {variation: v}\nx:\n  <<: *base\n",
			wantFlags:  []string{"base", "x"},
			wantReused: 0,
		},
		{
			name: "an alias is read as a whole", before: three,
			after:      "a: &a\n  variations: {v: 1}\n  defaultRule: {variation: v}\nb: *a\n",
			wantFlags:  []string{"a", "b"},
			wantReused: 0,
		},
		{
			name: "a duplicate flag is the decode error of the whole file", before: three,
			after:      treeFlag("a", 1, "") + treeFlag("a", 2, ""),
			wantFlags:  []string{"a", "b", "c"}, // the last good content is kept
			wantReason: treeDecode, sameAsFreshOnly: true,
		},
		{
			name:       "a second document is not an error and hides the unknown fields",
			before:     treeFlag("a", 1, "  bogus: 1\n"),
			after:      treeFlag("a", 1, "  bogus: 1\n") + "---\nz: 1\n",
			wantFlags:  []string{"a"},
			wantReused: 1,
		},
		{
			name: "a syntax error", before: three, after: "a: [\n",
			wantFlags:  []string{"a", "b", "c"}, // the last good content is kept
			wantReason: treeDecode, sameAsFreshOnly: true,
		},
		{
			name: "an empty file", before: three, after: "",
			wantReused: 0,
		},
		{
			name: "a list at the top", before: three, after: "- a\n- b\n",
			wantFlags:  []string{"a", "b", "c"}, // the last good content is kept
			wantReason: treeDecode, sameAsFreshOnly: true,
		},
		{
			name: "JSON text is read by the old readers", before: three,
			after:      `{"a": {"variations": {"v": 1}, "defaultRule": {"variation": "v"}, "bogus": 1}}`,
			wantFlags:  []string{"a"},
			wantReused: 0, wantUnknown: []string{treeUnknownA},
		},
		{
			name: "another format is read by the old readers", format: "toml", before: "",
			after:      "[a]\n[a.variations]\nv = 1\n[a.defaultRule]\nvariation = \"v\"\n",
			wantFlags:  []string{"a"},
			wantReused: 0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			format := tt.format
			if format == "" {
				format = flagspec.FormatYAML
			}

			texts := []string{tt.before, tt.after}
			if tt.before == "" {
				texts = []string{tt.after}
			}

			built := treeBuild(t, format, texts...)
			got := answerOf(t, built)

			assert.Equal(t, tt.wantReused, built.Stats.FlagsReused, "flags taken over")
			assert.Len(t, got.status.Rejected, tt.wantRejected, "flags rejected")
			assert.Equal(t, tt.wantUnknown, got.status.UnknownFieldPaths, "unknown fields")
			assert.Len(t, got.flags, len(tt.wantFlags), "flags held")

			for _, name := range tt.wantFlags {
				assert.Contains(t, got.flags, name)
			}

			if tt.wantReason != "" {
				assert.Equal(t, flagruntime.ObjectInvalid, got.status.State)
				assert.Equal(
					t,
					readerReason(t, format, tt.after),
					got.status.Reason,
					"the message of the engine parser",
				)
			}

			if tt.sameAsFreshOnly {
				return
			}

			fresh := answerOf(t, treeBuild(t, format, tt.after))
			assert.Equal(t, fresh.flags, got.flags, "the flags of a first build")
			assert.Equal(
				t,
				fresh.status.UnknownFieldPaths,
				got.status.UnknownFieldPaths,
				"unknown fields of a first build",
			)
			assert.Equal(t, fresh.status.UnknownFields, got.status.UnknownFields, "unknown count of a first build")
			assert.Equal(t, fresh.status.Rejected, got.status.Rejected, "rejections of a first build")

			if tt.wantReason == "" {
				assert.Equal(
					t,
					referenceUnknown(t, format, tt.after),
					got.status.UnknownFieldPaths,
					"the format reader",
				)
			}
		})
	}
}

// badYAMLFlag writes a flag without variations, which the engine rejects.
func badYAMLFlag(name string) string {
	return name + ":\n  defaultRule:\n    variation: v\n"
}

// readerReason is the reason the relay gave before a file that does not decode: the error of the engine parser.
func readerReason(t *testing.T, format, text string) string {
	t.Helper()

	_, err := dto.ConvertToFlagStruct([]byte(text), format)
	require.Error(t, err)

	return flagruntime.ErrDecode.Error() + ": " + err.Error()
}

// referenceUnknown is the unknown fields the relay reported before: the format reader over the whole file.
func referenceUnknown(t *testing.T, format, text string) []string {
	t.Helper()

	if format == flagspec.FormatTOML {
		return nil
	}

	_, info, err := flagspec.UnmarshalFlags([]byte(text), format)
	if err != nil {
		return nil
	}

	return flagruntime.CapUnknownFieldPaths(info.UnknownFields)
}

// TestBuilder_Build_ReusedFlagsShared reads a flag after the generation that holds it and checks that the two hold one
// value, so that a reload shares what did not change and the older generation holds nothing more than that.
func TestBuilder_Build_ReusedFlagsShared(t *testing.T) {
	t.Parallel()

	svc := newService(t)
	builder := flagruntime.NewBuilder(svc, flagruntime.BuilderOptions{})

	first, err := builder.Build(context.Background(), treeContent(t, 1, flagspec.FormatYAML,
		treeFlag("a", 1, "")+treeFlag("b", 2, "")))
	require.NoError(t, err)
	builder.Commit(first)

	second, err := builder.Build(context.Background(), treeContent(t, 2, flagspec.FormatYAML,
		treeFlag("a", 1, "")+treeFlag("b", 3, "")))
	require.NoError(t, err)

	oldSet, newSet := first.Runtime.FlagSets[treeSetName], second.Runtime.FlagSets[treeSetName]

	assert.Same(t, oldSet.Flags["a"], newSet.Flags["a"], "the flag that did not change is held once")
	assert.NotSame(t, oldSet.Flags["b"], newSet.Flags["b"], "the flag that changed is a new value")
	assert.Equal(t, 1, second.Stats.FlagsReused)
}

// TestBuilder_Build_ReusedFlagsReleased checks that a generation is not kept alive by the one that took flags over
// from it: after the swap, what only the old generation held (the flag that changed, its flag set) is collected, and
// what was shared stays with the new one.
func TestBuilder_Build_ReusedFlagsReleased(t *testing.T) {
	t.Parallel()

	builder := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{})

	var (
		changedOld weak.Pointer[flagdef.InternalFlag]
		setOld     weak.Pointer[flagruntime.FlagSet]
		runtimeOld weak.Pointer[flagruntime.Runtime]
	)

	build := func(gen uint64, text string) *flagruntime.Built {
		built, err := builder.Build(context.Background(), treeContent(t, gen, flagspec.FormatYAML, text))
		require.NoError(t, err)

		builder.Commit(built)

		return built
	}

	// the first generation is only seen through weak pointers once the second is built
	func() {
		first := build(1, treeFlag("a", 1, "")+treeFlag("b", 2, ""))
		set := first.Runtime.FlagSets[treeSetName]
		changedOld = weak.Make(set.Flags["b"])
		setOld = weak.Make(set)
		runtimeOld = weak.Make(first.Runtime)
	}()

	// the candidate lists the sets it replaced: it is dropped, as the engine drops it once the swap is done
	var runtimeNew *flagruntime.Runtime

	func() {
		second := build(2, treeFlag("a", 1, "")+treeFlag("b", 3, ""))
		require.Equal(t, 1, second.Stats.FlagsReused)

		runtimeNew = second.Runtime
	}()

	for range 3 {
		//nolint:revive // forces GC to assert replaced flag is not retained
		runtime.GC()
	}

	assert.Nil(t, changedOld.Value(), "the flag that changed is not held by the new generation")
	assert.Nil(t, setOld.Value(), "the flag set of the old generation is not held by the new one")
	assert.Nil(t, runtimeOld.Value(), "the old runtime is not held by the new one")
	assert.NotNil(t, runtimeNew.FlagSets[treeSetName].Flags["a"], "the flag that was shared is held")
}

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

	base := plainSlots()
	plain := anchorText(&base)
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

			built := treeBuild(t, flagspec.FormatYAML, tt.before, tt.after)
			fresh := treeBuild(t, flagspec.FormatYAML, tt.after)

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
				referenceUnknown(t, flagspec.FormatYAML, tt.after),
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
