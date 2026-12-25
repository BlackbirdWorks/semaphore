package flagruntime_test

import (
	"encoding/json/v2"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

const (
	docBetaAlice    = segHeader + "  - name: beta\n    members: [alice]\n"
	docBetaBob      = segHeader + "  - name: beta\n    members: [bob]\n"
	docOtherDave    = segHeader + "  - name: other\n    members: [dave]\n"
	docBetaTwice    = segHeader + "  - name: beta\n    members: [alice]\n  - name: beta\n    members: [bob]\n"
	docBetaDynamic  = segHeader + "  - name: beta\n    connection: nowhere\n"
	placeFirst      = "audiences/a.yaml"
	placeSecond     = "audiences/b.yaml"
	msgDefinedTwice = "a segment name is defined twice: the first definition stands, the later one is not loaded"

	msgMoreDefinedTwice = "more segment names are defined twice than are listed: the later definitions are not loaded"
)

// segFile is the segments object of a document at a place.
func segFile(place, doc string) flagruntime.Object {
	out := segObj(doc)
	out.Place = place

	return out
}

// conflictObjects are two segments objects and two flag sets: a lists the given sources, b lists the second object.
func conflictObjects(tb testing.TB, first, second string, listed ...string) objs {
	tb.Helper()

	return objs{
		"f1":      obj(flagruntime.KindFlags, []byte(betaFlagYAML)),
		segObject: segFile(placeFirst, first),
		segTwo:    segFile(placeSecond, second),
		setsName: setsObj(tb,
			flagspec.FlagSet{Name: "a", Sources: src("f1"), SegmentSources: listed, APIKeys: []string{keyA}},
			flagspec.FlagSet{Name: "b", Sources: src("f1"), SegmentSources: src(segTwo), APIKeys: []string{keyB}},
		),
	}
}

func conflict(kept, skipped string) []flagruntime.SegmentConflict {
	return []flagruntime.SegmentConflict{{Name: betaSegmentName, Kept: kept, Skipped: skipped}}
}

// Inside one flag set the first definition of a segment name stands: the order of the sources, then of the file.
func TestBuilder_Build_SegmentNameDefinedTwice(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		first         string
		second        string
		listed        []string
		wantConflicts []flagruntime.SegmentConflict
		wantStatic    int
		wantDynamic   int
		wantAlice     bool
		wantBob       bool
	}{
		{
			name: "two files", first: docBetaAlice, second: docBetaBob, listed: src(segObject, segTwo),
			wantConflicts: conflict(placeFirst, placeSecond), wantStatic: 1, wantAlice: true,
		},
		{
			name: "two files in the other order", first: docBetaAlice, second: docBetaBob,
			listed: src(segTwo, segObject), wantConflicts: conflict(placeSecond, placeFirst), wantStatic: 1,
			wantBob: true,
		},
		{
			name: "one file twice", first: docBetaTwice, second: docOtherDave, listed: src(segObject),
			wantConflicts: conflict(placeFirst, placeFirst), wantStatic: 1, wantAlice: true,
		},
		{
			name: "static before dynamic", first: docBetaAlice, second: docBetaDynamic, listed: src(segObject, segTwo),
			wantConflicts: conflict(placeFirst, placeSecond), wantStatic: 1, wantAlice: true,
		},
		{
			name: "dynamic before static", first: docBetaAlice, second: docBetaDynamic, listed: src(segTwo, segObject),
			wantConflicts: conflict(placeSecond, placeFirst), wantDynamic: 1,
		},
		{
			name: "different names", first: docBetaAlice, second: docOtherDave, listed: src(segObject, segTwo),
			wantStatic: 2, wantAlice: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, eval, _ := segmentRig(t)
			builder := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{})
			built := buildAndCommit(t, builder, content(1, conflictObjects(t, tt.first, tt.second, tt.listed...)))

			set := built.Runtime.FlagSets["a"]
			status := built.Runtime.Status.FlagSets["a"]
			alice, _ := evalBeta(t, eval, set, "alice")
			bob, _ := evalBeta(t, eval, set, "bob")

			assert.Equal(t, tt.wantAlice, alice)
			assert.Equal(t, tt.wantBob, bob)
			assert.Equal(t, flagruntime.StateServing, status.State, "a conflict does not degrade the flag set")
			require.NotNil(t, status.Segments)
			assert.Equal(t, tt.wantConflicts, status.Segments.Conflicts)
			assert.Equal(t, len(tt.wantConflicts), status.Segments.ConflictCount)
			assert.Equal(t, tt.wantStatic, status.Segments.Static)
			assert.Equal(t, tt.wantDynamic, status.Segments.Dynamic)
			assert.Empty(t, built.Runtime.Status.FlagSets["b"].Segments.Conflicts, "a flag set has its own names")
		})
	}
}

// A flag set that is only a placeholder tells /info of the definitions that are not loaded, as one that serves does.
func TestBuilder_Build_PlaceholderSegmentNameDefinedTwice(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		first         string
		second        string
		wantConflicts []flagruntime.SegmentConflict
		wantStatic    int
	}{
		{
			name: "two files", first: docBetaAlice, second: docBetaBob,
			wantConflicts: conflict(placeFirst, placeSecond), wantStatic: 1,
		},
		{
			name: "one file twice", first: docBetaTwice, second: docOtherDave,
			wantConflicts: conflict(placeFirst, placeFirst), wantStatic: 2,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			objects := conflictObjects(t, tt.first, tt.second)
			objects[setsName] = setsObj(t, flagspec.FlagSet{
				Name: "a", Sources: src("nothing"), SegmentSources: src(segObject, segTwo), APIKeys: []string{keyA},
			})

			builder := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{})
			status := buildAndCommit(t, builder, content(1, objects)).Runtime.Status.FlagSets["a"]

			require.Equal(t, flagruntime.StatePending, status.State)
			require.NotNil(t, status.Segments)
			assert.Equal(t, tt.wantConflicts, status.Segments.Conflicts)
			assert.Equal(t, len(tt.wantConflicts), status.Segments.ConflictCount)
			assert.Equal(t, tt.wantStatic, status.Segments.Static)
		})
	}
}

// The bound on the lines of one build counts the new conflicts only: one more than the bound is still told.
func TestEngine_SegmentNameConflictAfterTheBoundIsTold(t *testing.T) {
	t.Parallel()

	doc := func(count int) string {
		var out strings.Builder

		_, _ = out.WriteString(segHeader)

		for i := range count {
			fmt.Fprintf(&out, "  - name: s%02d\n    members: [alice]\n", i)
		}

		return out.String()
	}

	tests := []struct {
		name      string
		counts    []int // the names that both files define, round by round
		wantMore  []int // the notListed of each summary record
		wantLines int
	}{
		{name: "one more than the bound at once", counts: []int{21}, wantLines: 20, wantMore: []int{1}},
		{name: "one more after the bound was told", counts: []int{20, 21}, wantLines: 21},
		{name: "the rest is counted once", counts: []int{30, 30, 30}, wantLines: 20, wantMore: []int{10}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			logs := &lockedLog{}
			harness := newRigLogger(t, slog.New(slog.NewJSONHandler(logs, nil)), flagruntime.Hooks{})
			harness.start()

			for gen, count := range tt.counts {
				harness.feed(content(uint64(gen)+1, conflictObjects(t, doc(count), doc(count), segObject, segTwo)))
			}

			var more []int

			for record := range strings.Lines(logs.String()) {
				var line struct {
					Msg       string `json:"msg"`
					NotListed int    `json:"notListed"`
				}

				require.NoError(t, json.Unmarshal([]byte(record), &line, jsonkit.Lenient()))

				if line.Msg == msgMoreDefinedTwice {
					more = append(more, line.NotListed)
				}
			}

			assert.Equal(t, tt.wantLines, strings.Count(logs.String(), msgDefinedTwice))
			assert.Equal(t, tt.wantMore, more)
		})
	}
}

// One warn record tells a skipped definition once, until it goes away; list order decides at each build.
func TestEngine_SegmentNameConflictIsToldOncePerChange(t *testing.T) {
	t.Parallel()

	line := func(kept, skipped string) string {
		return `{"level":"WARN","msg":"` + msgDefinedTwice + `","component":"engine","segment":"beta",` +
			`"kept":"` + kept + `","skipped":"` + skipped + `","flagSetCount":1,"flagSets":["a"]}`
	}

	tests := []struct {
		name      string
		rounds    [][2]string // the documents of the two files, round by round
		wantLines []string
		wantBob   bool
	}{
		{
			name:      "the same conflict in every round",
			rounds:    [][2]string{{docBetaAlice, docBetaBob}, {docBetaAlice, docBetaBob}},
			wantLines: []string{line(placeFirst, placeSecond)},
		},
		{
			name:   "a later file starts to define the name: the served definition stands",
			rounds: [][2]string{{docBetaAlice, docOtherDave}, {docBetaAlice, docBetaBob}},
			wantLines: []string{
				line(placeFirst, placeSecond),
			},
		},
		{
			name:      "an earlier file starts to define the name: it takes over",
			rounds:    [][2]string{{docOtherDave, docBetaBob}, {docBetaAlice, docBetaBob}},
			wantLines: []string{line(placeFirst, placeSecond)},
		},
		{
			name: "a conflict that is removed and returns is told again",
			rounds: [][2]string{
				{docBetaAlice, docBetaBob}, {docBetaAlice, docOtherDave}, {docBetaAlice, docBetaBob},
			},
			wantLines: []string{line(placeFirst, placeSecond), line(placeFirst, placeSecond)},
		},
		{
			name:      "a file starts to define the name twice",
			rounds:    [][2]string{{docBetaAlice, docOtherDave}, {docBetaTwice, docOtherDave}},
			wantLines: []string{line(placeFirst, placeFirst)},
		},
		{
			name:    "no conflict",
			rounds:  [][2]string{{docOtherDave, docBetaBob}},
			wantBob: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			logs := &lockedLog{}
			handler := slog.NewJSONHandler(logs, &slog.HandlerOptions{
				Level: slog.LevelWarn,
				ReplaceAttr: func(_ []string, attr slog.Attr) slog.Attr {
					if attr.Key == slog.TimeKey {
						return slog.Attr{}
					}

					return attr
				},
			})
			harness := newRigLogger(t, slog.New(handler), flagruntime.Hooks{})
			harness.start()

			for gen, docs := range tt.rounds {
				harness.feed(content(uint64(gen)+1, conflictObjects(t, docs[0], docs[1], segObject, segTwo)))
			}

			var lines []string

			for record := range strings.Lines(logs.String()) {
				if strings.Contains(record, msgDefinedTwice) {
					lines = append(lines, strings.TrimSpace(record))
				}
			}

			require.Len(t, lines, len(tt.wantLines), "%v", lines)

			for i := range lines {
				assert.JSONEq(t, tt.wantLines[i], lines[i])
			}

			_, eval, _ := segmentRig(t)
			bob, _ := evalBeta(t, eval, harness.holder.Load().FlagSets["a"], "bob")
			assert.Equal(t, tt.wantBob, bob)
		})
	}
}

// One conflict of many flag sets is one record, which counts them and names the first; it is not told again while one
// of them has it.
func TestEngine_SegmentNameConflictOfManyFlagSetsIsToldOnce(t *testing.T) {
	t.Parallel()

	type record struct {
		Segment      string   `json:"segment"`
		FlagSets     []string `json:"flagSets"`
		FlagSetCount int      `json:"flagSetCount"`
	}

	told := func(count int, names ...string) record {
		return record{Segment: betaSegmentName, FlagSetCount: count, FlagSets: names}
	}

	tests := []struct {
		name        string
		counts      []int // the flag sets that have the conflict, round by round
		wantRecords []record
	}{
		{name: "one", counts: []int{1}, wantRecords: []record{told(1, "s00")}},
		{name: "as many as are named", counts: []int{5}, wantRecords: []record{
			told(5, "s00", "s01", "s02", "s03", "s04"),
		}},
		{name: "more than are named", counts: []int{40}, wantRecords: []record{
			told(40, "s00", "s01", "s02", "s03", "s04"),
		}},
		{name: "a flag set joins", counts: []int{1, 2}, wantRecords: []record{told(1, "s00")}},
		{name: "the conflict returns", counts: []int{2, 0, 2}, wantRecords: []record{
			told(2, "s00", "s01"), told(2, "s00", "s01"),
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			logs := &lockedLog{}
			harness := newRigLogger(t, slog.New(slog.NewJSONHandler(logs, nil)), flagruntime.Hooks{})
			harness.start()

			for gen, count := range tt.counts {
				// a flag set with one file, so that there is one when none has the conflict
				sets := []flagspec.FlagSet{{
					Name: "clean", Sources: src("f1"), SegmentSources: src(segObject), APIKeys: []string{keyB},
				}}
				for i := range count {
					sets = append(sets, flagspec.FlagSet{
						Name: fmt.Sprintf("s%02d", i), Sources: src("f1"), SegmentSources: src(segObject, segTwo),
						APIKeys: []string{fmt.Sprintf("set-%02d", i)},
					})
				}

				harness.feed(content(uint64(gen)+1, objs{
					"f1":      obj(flagruntime.KindFlags, []byte(betaFlagYAML)),
					segObject: segFile(placeFirst, docBetaAlice),
					segTwo:    segFile(placeSecond, docBetaBob),
					setsName:  setsObj(t, sets...),
				}))
			}

			var records []record

			for text := range strings.Lines(logs.String()) {
				if !strings.Contains(text, msgDefinedTwice) {
					continue
				}

				var line record

				require.NoError(t, json.Unmarshal([]byte(text), &line, jsonkit.Lenient()))

				records = append(records, line)
			}

			assert.Equal(t, tt.wantRecords, records)
		})
	}
}
