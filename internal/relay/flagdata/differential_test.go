package flagdata_test

import (
	"bytes"
	"crypto/sha256"
	"embed"
	"encoding/hex"
	jsonv2 "encoding/json/v2"
	"fmt"
	"os"
	"os/exec"
	"path"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagdata"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/testhelpers/fixture"
)

//go:embed testdata/fixtures
var goldenFS embed.FS

const (
	goldenCold   = "differential-cold.txt"
	goldenReload = "differential-reload.txt"
	// listedFlags is the size of a flag set up to which every flag is listed in the golden files.
	listedFlags = 100
	diffSetKey  = "flagsets/diff.yaml"
	// caseHeader starts the section of a case in a golden file.
	caseHeader = "\n== "
	// zoneHelperEnv marks the process that reports what it builds in the zone it runs in.
	zoneHelperEnv = "SEMAPHORE_FLAGDATA_ZONE_HELPER"
	rowPrefix     = "ROW "
	// noonUnix is 2030-01-01T12:00:00Z, the instant whose offset in the zone of the process the helper reports.
	noonUnix = 1893499200
)

// setText is the flag set file of a case.
func setText(tcase *corpusCase) string {
	var text strings.Builder

	if !tcase.public {
		_, _ = text.WriteString("apiKeys: [key-a]\n")
	}

	for _, kind := range []flagsource.FileKind{flagsource.FileFlags, flagsource.FileSegments} {
		heading := true

		for i := range tcase.files {
			if tcase.files[i].kind != kind {
				continue
			}

			if heading {
				_, _ = text.WriteString(string(kind) + ":\n")

				heading = false
			}

			_, _ = text.WriteString("  - {key: " + tcase.files[i].key + "}\n")
		}
	}

	return text.String()
}

// eventOf is the event of a flag set file whose files hold the bodies that bodyOf gives.
func eventOf(tcase *corpusCase, bodyOf func(*corpusFile) string) flagsource.Event {
	text := setText(tcase)
	sum := sha256.New()
	_, _ = sum.Write([]byte(text))

	event := flagsource.Event{Kind: flagsource.KindSet, Set: ref(diffSetKey), Bytes: []byte(text)}

	for i := range tcase.files {
		body := bodyOf(&tcase.files[i])
		_, _ = sum.Write([]byte(body))

		fsum := sha256.Sum256([]byte(body))
		event.Files = append(event.Files, flagsource.File{
			Ref: ref(
				tcase.files[i].key,
			),
			Kind:   tcase.files[i].kind,
			Marker: hex.EncodeToString(fsum[:]),
			Bytes:  []byte(body),
		})
	}

	event.Marker = hex.EncodeToString(sum.Sum(nil))

	return event
}

// loadMode is what a case loads before its files: nothing, an unrelated version, or an earlier revision of the same
// files (the flags are the same texts, so a reader that keeps what it read of a flag finds them again).
type loadMode int

const (
	loadCold loadMode = iota
	loadReload
	loadRevision
)

// revisionOf is the file with a comment or a space added at its end (other bytes, the same flags), or the earlier
// revision that the case names (some flags changed, the others the same).
func revisionOf(file *corpusFile) string {
	if file.earlier != "" {
		return file.earlier
	}

	if strings.HasSuffix(file.key, "."+extJSON) {
		return file.body + "\n"
	}

	return file.body + "\n# earlier\n"
}

// outcome is what outcomeOf found: the text of the answer, the canonical text of the flags built, and the number of
// flags objects that the builders read from a tree that the consumer handed over.
type outcome struct {
	text   string
	detail string
	trees  int
}

// outcomeOf loads one flag set file as the relay does: the consumer validates its files, the builder builds what the
// consumer hands over, and the result is written as text: the status, the problems, every object with its states,
// reasons, rejections, warnings and unknown fields, and a digest of every built flag. With reload set, a first
// version of the files is loaded before.
func outcomeOf(t *testing.T, tcase *corpusCase, mode loadMode) outcome {
	t.Helper()

	rec := &recorder{}
	clk := newFakeClock()
	cons := flagdata.New(
		&flagdata.Config{Applier: rec, Now: clk.Now, MaxTotalBytes: tcase.maxBytes, HeldTreeBytes: tcase.heldTreeBytes},
	)

	svc := flagdef.NewService()
	t.Cleanup(svc.Close)

	builder := flagruntime.NewBuilder(svc, flagruntime.BuilderOptions{})

	var (
		runtime *flagruntime.Runtime
		done    int
		trees   int
	)

	apply := func() {
		for _, content := range rec.all()[done:] {
			built, err := builder.Build(t.Context(), content)
			require.NoError(t, err)

			builder.Commit(built)

			trees += built.Stats.TreesTaken
			runtime = built.Runtime
			done++
		}
	}

	feed := func(event flagsource.Event) {
		cons.Handle(t.Context(), &event)

		end := pass(diffSetKey)
		cons.Handle(t.Context(), &end)
		apply()
	}

	switch mode {
	case loadReload:
		feed(eventOf(tcase, baseFile))
	case loadRevision:
		feed(eventOf(tcase, revisionOf))
	case loadCold:
	}

	feed(eventOf(tcase, func(file *corpusFile) string { return file.body }))

	var out strings.Builder

	status := cons.Status()

	fmt.Fprintf(&out, "generation=%d flagSets=%d flags=%d lastError=%q\n",
		status.Generation, status.FlagSets, status.Flags, status.LastError)

	for _, problem := range status.Invalid {
		fmt.Fprintf(
			&out,
			"invalid file=%s keptPrevious=%t reason=%q\n",
			problem.File,
			problem.KeptPrevious,
			problem.Reason,
		)
	}

	if runtime == nil {
		_, _ = out.WriteString("no runtime\n")

		return outcome{text: out.String(), trees: trees}
	}

	var detail strings.Builder

	describe(t, &out, &detail, runtime)

	return outcome{text: out.String(), detail: detail.String(), trees: trees}
}

// describe writes what a runtime serves and reports.
func describe(t *testing.T, out, detail *strings.Builder, runtime *flagruntime.Runtime) {
	t.Helper()

	names := make([]string, 0, len(runtime.Status.Objects))
	for name := range runtime.Status.Objects {
		names = append(names, name)
	}

	slices.Sort(names)

	for _, name := range names {
		// the checksum is in the name of a flags object, and the set document is told by its flags
		obj := *runtime.Status.Objects[name]
		obj.Checksum = ""

		encoded, err := jsonv2.Marshal(&obj, jsonkit.Wire(), jsonv2.Deterministic(true))
		require.NoError(t, err)

		_, _ = out.WriteString("object " + string(encoded) + "\n")
	}

	sets := make([]string, 0, len(runtime.FlagSets))
	for name := range runtime.FlagSets {
		sets = append(sets, name)
	}

	slices.Sort(sets)

	for _, name := range sets {
		describeSet(t, out, detail, name, runtime.FlagSets[name])
	}
}

// describeSet writes the flags of a flag set: each by a digest of its definition, a large set by one digest of all.
func describeSet(t *testing.T, out, detail *strings.Builder, name string, set *flagruntime.FlagSet) {
	t.Helper()

	fmt.Fprintf(out, "flagset %s flags=%d\n", name, len(set.Flags))

	flags := make([]string, 0, len(set.Flags))
	for flag := range set.Flags {
		flags = append(flags, flag)
	}

	slices.Sort(flags)

	all := sha256.New()

	for _, flag := range flags {
		encoded, err := jsonv2.Marshal(set.Flags[flag], jsonkit.Wire(), jsonv2.Deterministic(true))
		if err != nil {
			// a value that JSON cannot hold (NaN): a fixed word stands for the definition, as the text of the error of
			// the encoder differs from one process to the next
			encoded = []byte("unencodable")
		}

		sum := sha256.Sum256(encoded)

		// the canonical text of the flag, for the report of a failure: the golden files hold its digest only
		fmt.Fprintf(detail, "  flag %q %s\n", flag, encoded)

		_, _ = all.Write([]byte(flag))
		_, _ = all.Write(sum[:])

		if len(flags) <= listedFlags {
			fmt.Fprintf(out, "  flag %q %s\n", flag, hex.EncodeToString(sum[:8]))
		}
	}

	if len(flags) > listedFlags {
		fmt.Fprintf(out, "  all flags %s\n", hex.EncodeToString(all.Sum(nil)[:8]))
	}
}

// minCorpus is a floor for the size of the corpus that does not come from the golden files: a loader that skips cases,
// with the golden files rewritten to match, would shrink both, and this number would still hold. Raise it when cases
// are added; lower it only when cases are removed on purpose.
const minCorpus = 280

// assertCorpusSize checks that the corpus is no smaller than the floor, also while the golden files are being
// rewritten, and that every golden file has one section for each case of the corpus. The second check is not made
// while the golden files are being rewritten: they are about to say what the corpus is.
func assertCorpusSize(t *testing.T, cases []corpusCase) {
	t.Helper()

	assert.GreaterOrEqual(t, len(cases), minCorpus, "cases of the corpus")

	if os.Getenv(fixture.UpdateEnv) != "" {
		return
	}

	for _, golden := range []string{goldenCold, goldenReload} {
		assert.Len(t, cases, strings.Count("\n"+fixture.ReadString(t, goldenFS, golden), caseHeader), golden)
	}
}

// Every flag set file of the corpus, loaded cold and loaded as a reload of an earlier version, gives the answer that
// the golden files hold. The golden files were written by the load path as it was before the change that parses a
// changed file once, so a change of that path that moves an accepted file, a refused one, an error text, a problem or
// a built flag fails here.
func TestLoadPath_Differential(t *testing.T) {
	t.Parallel()

	cases := corpusCases(t)

	assertCorpusSize(t, cases)

	for _, mode := range []struct {
		golden string
		load   loadMode
		// wantTrees is how many flags objects the builders read from a tree, for cases that hold one file of each
		// format: a YAML file and a JSON file come with a tree, a TOML file does not; a reload reads two files.
		wantTrees int
	}{{goldenCold, loadCold, 1}, {goldenReload, loadReload, 2}} {
		t.Run(strings.TrimSuffix(path.Base(mode.golden), ".txt"), func(t *testing.T) {
			t.Parallel()

			results := make([]string, len(cases))
			details := make([]string, len(cases))
			trees := make([]int, len(cases))

			// the group returns when its parallel cases have ended: the answers are read after it, with a live context
			runCases(t, cases, func(t *testing.T, i int) {
				t.Helper()

				got := outcomeOf(t, &cases[i], mode.load)
				results[i], details[i], trees[i] = got.text, got.detail, got.trees
			})

			var out strings.Builder

			for i := range cases {
				fmt.Fprintf(&out, "== %s\n%s", cases[i].name, results[i])
			}

			fixture.Assert(t, goldenFS, mode.golden, out.String())

			assertTreeCounts(t, cases, trees, mode.wantTrees)

			if t.Failed() {
				reportChanged(t, fixture.ReadString(t, goldenFS, mode.golden), cases, results, details)
			}
		})
	}
}

// runCases runs every case as a parallel subtest of a group and returns when all of them have ended.
func runCases(t *testing.T, cases []corpusCase, run func(t *testing.T, i int)) {
	t.Helper()

	t.Run("cases", func(t *testing.T) {
		for i := range cases {
			t.Run(cases[i].name, func(t *testing.T) {
				t.Parallel()

				run(t, i)
			})
		}
	})
}

// assertTreeCounts checks, for the cases that hold one file of each format, how many flags objects the builders read
// from a tree: the path that the golden files describe is the one with trees.
func assertTreeCounts(t *testing.T, cases []corpusCase, trees []int, wantTrees int) {
	t.Helper()

	want := map[string]int{
		"flags-types.yaml": wantTrees,
		"flags-types.json": wantTrees,
		"flags-types.toml": 0,
	}

	for i := range cases {
		if wantCount, named := want[cases[i].name]; named {
			assert.Equal(t, wantCount, trees[i], cases[i].name)
		}
	}
}

// A case answers differently cold and as a reload of an earlier version (the generation is 2, and a refused file keeps
// what the first load built), except the cases whose files never reach a builder as flags: a refused name, a refused
// size and the segments files. The count of those cases is computed from the corpus, so the corpus can grow: what is
// pinned is which cases they are, by name, and that every other case has a closer earlier version to be a reload of.
func TestLoadPath_ReloadDiffersFromCold(t *testing.T) {
	t.Parallel()

	same := map[string]bool{
		"set-bad-extension": true, "set-limit-over": true, "set-no-extension": true,
	}

	for _, ext := range []string{extYAML, extJSON, extTOML} {
		for _, kind := range []string{"segments-bad", "segments-dynamic", "segments-static"} {
			same[kind+"."+ext] = true
		}
	}

	cases := corpusCases(t)

	for i := range cases {
		t.Run(cases[i].name, func(t *testing.T) {
			t.Parallel()

			cold := outcomeOf(t, &cases[i], loadCold).text
			reload := outcomeOf(t, &cases[i], loadReload).text

			assert.Equal(t, same[cases[i].name], cold == reload, "the answer is the same cold and as a reload")
		})
	}
}

// A flag set file that was loaded before as the same flags with other bytes (a comment added) ends in the same
// state as a cold load of it, whatever the load path keeps of the flags it read the first time: only the number of
// the generation differs.
func TestLoadPath_RevisionEqualsCold(t *testing.T) {
	t.Parallel()

	cases := corpusCases(t)

	for i := range cases {
		t.Run(cases[i].name, func(t *testing.T) {
			t.Parallel()

			cold := outcomeOf(t, &cases[i], loadCold).text
			revised := outcomeOf(t, &cases[i], loadRevision).text

			assert.Equal(t, withoutGeneration(cold), withoutGeneration(revised))
		})
	}
}

// withoutGeneration blanks the number of the generation in the text of an outcome.
func withoutGeneration(outcome string) string {
	return regexp.MustCompile(`generation=\d+`).ReplaceAllString(outcome, "generation=N")
}

// reportChanged says what the flags are of each case whose answer differs from the golden file: the golden files hold
// a digest of every flag, so the canonical text of the flag that now differs is what a reader needs to see.
func reportChanged(t *testing.T, golden string, cases []corpusCase, results, details []string) {
	t.Helper()

	for i := range cases {
		if strings.Contains(golden, "== "+cases[i].name+"\n"+results[i]) {
			continue
		}

		t.Logf("the answer for %s differs from the golden file; its flags are now:\n%s", cases[i].name, details[i])
	}
}

// dateOf are the dates (the date of a step or a progressive rollout, the start and the end of an experimentation) that
// the canonical text of a built flag holds, in the order of the text.
var dateOf = regexp.MustCompile(`"(?:date|start|end)":"[^"]*"`)

// datesWant is each case of the corpus that holds a TOML date, with the dates that its built flag has: a date or a
// date-time with no offset is UTC, a date with an offset is the instant it names, a string is untouched. These are the
// same in every zone of the server.
func datesWant() map[string][]string {
	const (
		noon     = `"date":"2030-01-01T12:00:00Z"`
		midnight = `"date":"2030-01-01T00:00:00Z"`
		endDay   = `"end":"2030-01-02T00:00:00Z"`
	)

	return map[string][]string{
		"toml-date":              {noon},
		"toml-date-day":          {midnight},
		"toml-date-frac":         {`"date":"2030-01-01T12:00:00.5Z"`},
		"toml-date-local":        {noon},
		"toml-date-plus2":        {`"date":"2030-01-01T12:00:00+02:00"`},
		"toml-date-string":       {noon},
		"toml-exp-local":         {`"start":"2030-01-01T12:00:00Z"`, endDay},
		"toml-progressive-local": {noon, `"date":"2030-01-03T00:00:00Z"`},
	}
}

// datesOf is the dates of the flags that a case builds, cold.
func datesOf(t *testing.T, tcase *corpusCase) []string {
	t.Helper()

	return dateOf.FindAllString(outcomeOf(t, tcase, loadCold).detail, -1)
}

// A TOML date or time with no offset is UTC, as the date of a step, of a progressive rollout and of an experimentation:
// this process runs in goldenZone, which is not UTC, and the built flags show the UTC instant. This differs from GO
// Feature Flag, which reads such a date in the zone of the server.
func TestLoadPath_OffsetlessDatesAreUTC(t *testing.T) {
	t.Parallel()

	cases := corpusCases(t)

	for name, want := range datesWant() {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			index := slices.IndexFunc(cases, func(c corpusCase) bool { return c.name == name })
			require.GreaterOrEqual(t, index, 0)

			assert.Equal(t, want, datesOf(t, &cases[index]))
		})
	}
}

// TestZoneHelper is the process of TestLoadPath_DatesDoNotDependOnTheZone: run with the zone of the process in TZ, it
// reports the dates that the cases of datesWant build. Run on its own, it does nothing.
func TestZoneHelper(t *testing.T) {
	if os.Getenv(zoneHelperEnv) == "" {
		return
	}

	t.Parallel()

	_, offset := time.Unix(noonUnix, 0).Zone()
	_, _ = fmt.Fprintf(os.Stdout, "%szone=%d\n", rowPrefix, offset)

	cases := corpusCases(t)

	for name := range datesWant() {
		index := slices.IndexFunc(cases, func(c corpusCase) bool { return c.name == name })
		require.GreaterOrEqual(t, index, 0)

		_, _ = fmt.Fprintf(os.Stdout, "%s%s=%s\n", rowPrefix, name, strings.Join(datesOf(t, &cases[index]), " "))
	}
}

// The flags built from a TOML file are the same in every zone of the server: the process of the test is run again
// with each zone, and the dates it builds are the ones of datesWant.
func TestLoadPath_DatesDoNotDependOnTheZone(t *testing.T) {
	t.Parallel()

	zones := []struct {
		name   string
		offset string // of 2030-01-01 12:00 in the zone
	}{
		{name: "UTC", offset: "0"},
		{name: "America/Chicago", offset: "-21600"},
		{name: "Asia/Kolkata", offset: "19800"},
	}

	for _, zone := range zones {
		t.Run(zone.name, func(t *testing.T) {
			t.Parallel()

			cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestZoneHelper$")
			cmd.Env = append(os.Environ(), "TZ="+zone.name, zoneHelperEnv+"=1", "GOCOVERDIR="+t.TempDir())

			var stdout, stderr bytes.Buffer

			cmd.Stdout, cmd.Stderr = &stdout, &stderr
			require.NoError(t, cmd.Run(), stderr.String()+stdout.String())

			got := map[string]string{}

			for line := range strings.Lines(stdout.String()) {
				if row, found := strings.CutPrefix(line, rowPrefix); found {
					key, value, _ := strings.Cut(strings.TrimSuffix(row, "\n"), "=")
					got[key] = value
				}
			}

			require.Equal(t, zone.offset, got["zone"], "the helper process runs in the zone")

			for name, want := range datesWant() {
				assert.Equal(t, strings.Join(want, " "), got[name], name)
			}
		})
	}
}

// A flag set file whose trees are all over the bound (none is held, the builder parses every file itself) ends in the
// state that the golden files hold: the path with no tree and the path with a tree give the same answer.
func TestLoadPath_NoTreesEqualsGolden(t *testing.T) {
	t.Parallel()

	cases := corpusCases(t)

	for i := range cases {
		cases[i].heldTreeBytes = -1
	}

	for _, mode := range []struct {
		golden string
		load   loadMode
	}{{goldenCold, loadCold}, {goldenReload, loadReload}} {
		t.Run(strings.TrimSuffix(mode.golden, ".txt"), func(t *testing.T) {
			t.Parallel()

			results := make([]string, len(cases))
			trees := make([]int, len(cases))

			runCases(t, cases, func(t *testing.T, i int) {
				t.Helper()

				got := outcomeOf(t, &cases[i], mode.load)
				results[i], trees[i] = got.text, got.trees
			})

			var out strings.Builder

			for i := range cases {
				fmt.Fprintf(&out, "== %s\n%s", cases[i].name, results[i])
			}

			// the golden files are written by the test above: in an update run the answer with trees is the reference
			want := fixture.ReadString(t, goldenFS, mode.golden)
			if os.Getenv(fixture.UpdateEnv) != "" {
				want = withTrees(t, cases, mode.load)
			}

			assert.Equal(t, want, out.String())
			assert.Zero(t, slices.Max(trees), "a tree was read although none was held")
		})
	}
}

// withTrees is the text of the golden file of a mode as the load path with trees gives it.
func withTrees(t *testing.T, cases []corpusCase, mode loadMode) string {
	t.Helper()

	var out strings.Builder

	for i := range cases {
		with := cases[i]
		with.heldTreeBytes = 0

		fmt.Fprintf(&out, "== %s\n%s", with.name, outcomeOf(t, &with, mode).text)
	}

	return out.String()
}
