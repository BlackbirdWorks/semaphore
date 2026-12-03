package flagdata_test

import (
	"cmp"
	"crypto/sha256"
	"embed"
	"encoding/hex"
	jsonv2 "encoding/json/v2"
	"fmt"
	"path"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagruntime"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/testhelpers/fixture"
)

//go:embed testdata/fixtures
var fixtures embed.FS

// corpusFiles are the flag files that the load path reads in the differential test: the examples of the documents and
// the flag files of the test data of the repository, as they were when the golden files were made.
//
//go:embed testdata/corpus
var corpusFiles embed.FS

const (
	corpusDir    = "testdata/corpus"
	goldenCold   = "differential-cold.txt"
	goldenReload = "differential-reload.txt"
	// listedFlags is the size of a flag set up to which every flag is listed in the golden files.
	listedFlags   = 100
	extYAML       = "yaml"
	extJSON       = "json"
	extTOML       = "toml"
	extYML        = "yml"
	jsonOneFlag   = `{"f": {"variations": {"a": 1}, "defaultRule": {"variation": "a"}}}`
	corpusFileKey = "flags/c."
	corpusSetBody = "apiKeys: [key-a]\nflags:\n  - {key: flags/c.%s}\n"
)

// corpusCase is one flag file that the load path reads.
type corpusCase struct {
	name string
	ext  string
	body string
}

// hand are the malformed and the odd flag files that no document or test file holds: a duplicate key, an anchor, a
// merge key, a second document, a type error, an unknown field, a date, an empty file.
func hand() []corpusCase {
	const (
		good = "f:\n  variations: {a: 1, b: 2}\n  defaultRule: {variation: a}\n"
		two  = good + "g:\n  variations: {a: true, b: false}\n  defaultRule: {variation: b}\n"
	)

	cases := []corpusCase{
		{"empty", extYAML, ""},
		{"blank", extYAML, "\n\n  \n"},
		{"comment-only", extYAML, "# nothing here\n"},
		{"good", extYAML, good},
		{"good-two", extYAML, two},
		{"duplicate-flag", extYAML, good + good},
		{"duplicate-field", extYAML, "f:\n  variations: {a: 1}\n  variations: {a: 2}\n  defaultRule: {variation: a}\n"},
		{"anchor-alias", extYAML, "f: &f\n  variations: {a: 1}\n  defaultRule: {variation: a}\ng: *f\n"},
		{
			"merge-key",
			extYAML,
			"base: &b\n  variations: {a: 1}\n  defaultRule: {variation: a}\nf:\n  <<: *b\n  trackEvents: false\n",
		},
		{"anchored-variation", extYAML, "f:\n  variations: {a: &v 1, b: *v}\n  defaultRule: {variation: a}\n"},
		{"second-document", extYAML, good + "---\nh:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n"},
		{"second-document-invalid", extYAML, good + "---\n- not\n- a mapping: [\n"},
		{"leading-document-marker", extYAML, "---\n" + good},
		{"type-error-variations", extYAML, "f:\n  variations: [1, 2]\n  defaultRule: {variation: a}\n"},
		{"type-error-track", extYAML, "f:\n  variations: {a: 1}\n  trackEvents: [x]\n  defaultRule: {variation: a}\n"},
		{
			"type-error-percentage",
			extYAML,
			"f:\n  variations: {a: 1, b: 2}\n  defaultRule: {percentage: {a: x, b: 50}}\n",
		},
		{"unknown-field", extYAML, "f:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n  bogus: 1\n"},
		{"unknown-nested", extYAML, "f:\n  variations: {a: 1}\n  defaultRule: {variation: a, bogus: {x: 1}}\n"},
		{
			"unknown-and-good",
			extYAML,
			good + "g:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n  extra: [1, 2]\n",
		},
		{"no-variations", extYAML, "f:\n  defaultRule: {variation: a}\n"},
		{"unknown-variation", extYAML, "f:\n  variations: {a: 1}\n  defaultRule: {variation: nope}\n"},
		{
			"bad-query",
			extYAML,
			"f:\n  variations: {a: 1}\n  targeting:\n    - query: key eq\n      variation: a\n  defaultRule: {variation: a}\n",
		},
		{"one-bad-one-good", extYAML, good + "g:\n  variations: {a: 1}\n  defaultRule: {variation: zz}\n"},
		{
			"date-quoted",
			extYAML,
			"f:\n  variations: {a: 1, b: 2}\n  defaultRule: {variation: a}\n  scheduledRollout:\n" +
				"    - date: \"2030-01-01T12:00:00Z\"\n      variations: {a: 2}\n",
		},
		{
			"date-unquoted",
			extYAML,
			"f:\n  variations: {a: 1, b: 2}\n  defaultRule: {variation: a}\n  scheduledRollout:\n" +
				"    - date: 2030-01-01T12:00:00Z\n      variations: {a: 2}\n",
		},
		{
			"date-plain-day",
			extYAML,
			"f:\n  variations: {a: 1, b: 2}\n  defaultRule: {variation: a}\n  scheduledRollout:\n" +
				"    - date: 2030-01-01\n      variations: {a: 2}\n",
		},
		{"date-bad", extYAML, "f:\n  variations: {a: 1, b: 2}\n  defaultRule: {variation: a}\n  scheduledRollout:\n" +
			"    - date: \"tomorrow\"\n      variations: {a: 2}\n"},
		{
			"date-anchored",
			extYAML,
			"f:\n  variations: {a: 1, b: 2}\n  defaultRule: {variation: a}\n  scheduledRollout:\n" +
				"    - date: &d \"2030-01-01T12:00:00Z\"\n      variations: {a: 2}\n",
		},
		{
			"date-and-flag-after",
			extYAML,
			"f:\n  variations: {a: 1, b: 2}\n  defaultRule: {variation: a}\n  experimentation:\n" +
				"    start: \"2030-01-01T12:00:00Z\"\n    end: \"2030-02-01T12:00:00+02:00\"\n" +
				"g:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n",
		},
		{"top-level-list", extYAML, "- f\n- g\n"},
		{"top-level-scalar", extYAML, "just text\n"},
		{"non-string-key", extYAML, "1:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n"},
		{"null-key", extYAML, "~:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n"},
		{"flag-null", extYAML, "f:\n"},
		{"flag-scalar", extYAML, "f: 3\n"},
		{"tab-indent", extYAML, "f:\n\tvariations: {a: 1}\n"},
		{"unterminated-flow", extYAML, "f: {variations: {a: 1\n"},
		{"invalid-utf8", extYAML, "f:\n  variations: {a: \"\xff\xfe\"}\n  defaultRule: {variation: a}\n"},
		{"json-text-in-yaml", extYAML, jsonOneFlag},
		{
			"json-text-with-comment",
			extYAML,
			"{\"f\": {\"variations\": {\"a\": 1}, \"defaultRule\": {\"variation\": \"a\"}}} # tail\n",
		},
		{
			"deep-nesting",
			extYAML,
			"f:\n  variations: {a: " + strings.Repeat(
				"[",
				400,
			) + strings.Repeat(
				"]",
				400,
			) + "}\n  defaultRule: {variation: a}\n",
		},
		{
			"long-string",
			extYAML,
			"f:\n  variations: {a: \"" + strings.Repeat("x", 1<<20) + "\"}\n  defaultRule: {variation: a}\n",
		},
		{"json-good", extJSON, `{"f": {"variations": {"a": 1, "b": 2}, "defaultRule": {"variation": "a"}}}`},
		{"json-empty-object", extJSON, `{}`},
		{"json-empty", extJSON, ``},
		{"json-trailing-comma", extJSON, `{"f": {"variations": {"a": 1},}}`},
		{
			"json-duplicate-flag",
			extJSON,
			`{"f": {"variations": {"a": 1}, "defaultRule": {"variation": "a"}}, "f": {"variations": {"a": 2}}}`,
		},
		{
			"json-unknown-field",
			extJSON,
			`{"f": {"variations": {"a": 1}, "defaultRule": {"variation": "a"}, "bogus": 1}}`,
		},
		{"json-type-error", extJSON, `{"f": {"variations": [1], "defaultRule": {"variation": "a"}}}`},
		{"json-date", extJSON, `{"f": {"variations": {"a": 1, "b": 2}, "defaultRule": {"variation": "a"}, ` +
			`"scheduledRollout": [{"date": "2030-01-01T12:00:00Z", "variations": {"a": 2}}]}}`},
		{"json-two-values", extJSON, `{"f": {"variations": {"a": 1}}} {"g": 1}`},
		{"json-array", extJSON, `[1, 2]`},
		{"toml-good", extTOML, "[f]\n[f.variations]\na = 1\nb = 2\n[f.defaultRule]\nvariation = \"a\"\n"},
		{"toml-empty", extTOML, ""},
		{"toml-bad", extTOML, "[f\nvariations = 1\n"},
		{"toml-unknown-field", extTOML, "[f]\nbogus = 1\n[f.variations]\na = 1\n[f.defaultRule]\nvariation = \"a\"\n"},
		{"toml-duplicate", extTOML, "[f]\n[f.variations]\na = 1\n[f]\n"},
		{"toml-date", extTOML, "[f]\n[f.variations]\na = 1\nb = 2\n[f.defaultRule]\nvariation = \"a\"\n" +
			"[[f.scheduledRollout]]\ndate = 2030-01-01T12:00:00Z\n[f.scheduledRollout.variations]\na = 2\n"},
		{"yml-extension", extYML, good},
		{"huge-many-flags", extYAML, manyFlags(20000, "")},
	}

	return cases
}

// corpus lists the flag files of the differential test: the hand made ones and the files of the embedded corpus.
func corpus(t *testing.T) []corpusCase {
	t.Helper()

	cases := slices.Grow(hand(), 300)

	files, err := corpusFiles.ReadDir(corpusDir)
	require.NoError(t, err)

	for _, entry := range files {
		body, readErr := corpusFiles.ReadFile(path.Join(corpusDir, entry.Name()))
		require.NoError(t, readErr)

		cases = append(cases, corpusCase{
			name: entry.Name(), ext: strings.TrimPrefix(path.Ext(entry.Name()), "."), body: string(body),
		})
	}

	return cases
}

// baseFile is the flag file that a reload starts from, in the format of the file.
func baseFile(ext string) string {
	switch ext {
	case extJSON:
		return `{"base": {"variations": {"a": 1}, "defaultRule": {"variation": "a"}}}`
	case extTOML:
		return "[base]\n[base.variations]\na = 1\n[base.defaultRule]\nvariation = \"a\"\n"
	default:
		return "base:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n"
	}
}

// outcomeOf loads one flag file as the relay does: the consumer validates it, the builder builds what the consumer
// hands over, and the result is written as text, error texts and built flags included. With reload set, a first
// version of the file is loaded before it.
func outcomeOf(t *testing.T, tcase corpusCase, reload bool) string {
	t.Helper()

	rig := newRig(t)

	svc := flagdef.NewService()
	t.Cleanup(svc.Close)

	builder := flagruntime.NewBuilder(svc, flagruntime.BuilderOptions{})
	key := corpusFileKey + tcase.ext
	body := fmt.Sprintf(corpusSetBody, tcase.ext)

	var (
		runtime *flagruntime.Runtime
		done    int
	)

	apply := func() {
		for _, content := range rig.rec.all()[done:] {
			built, err := builder.Build(t.Context(), content)
			require.NoError(t, err)

			builder.Commit(built)

			runtime = built.Runtime
			done++
		}
	}

	if reload {
		rig.feed(setEvent(setOne, body, map[string]string{key: baseFile(tcase.ext)}), pass(setOne))
		apply()
	}

	rig.feed(setEvent(setOne, body, map[string]string{key: tcase.body}), pass(setOne))
	apply()

	var out strings.Builder

	status := rig.cons.Status()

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
		out.WriteString("no runtime\n")

		return out.String()
	}

	describe(t, &out, runtime)

	return out.String()
}

// describe writes what a runtime serves and reports: the objects with their states, reasons, rejected flags and
// unknown fields, the flag sets, and a digest of every built flag.
func describe(t *testing.T, out *strings.Builder, runtime *flagruntime.Runtime) {
	t.Helper()

	names := make([]string, 0, len(runtime.Status.Objects))
	for name := range runtime.Status.Objects {
		names = append(names, name)
	}

	slices.Sort(names)

	for _, name := range names {
		obj := runtime.Status.Objects[name]
		fmt.Fprintf(out, "object %s kind=%s state=%s flags=%d unknown=%d reason=%q unknownPaths=%q\n",
			obj.Name, obj.Kind, obj.State, obj.Flags, obj.UnknownFields, obj.Reason, obj.UnknownFieldPaths)

		for _, rej := range obj.Rejected {
			fmt.Fprintf(out, "  rejected flag=%q kept=%t reason=%q\n", rej.Flag, rej.Kept, rej.Reason)
		}
	}

	sets := make([]string, 0, len(runtime.FlagSets))
	for name := range runtime.FlagSets {
		sets = append(sets, name)
	}

	slices.Sort(sets)

	for _, name := range sets {
		set := runtime.FlagSets[name]
		fmt.Fprintf(out, "flagset %s flags=%d\n", name, len(set.Flags))

		flags := make([]string, 0, len(set.Flags))
		for flag := range set.Flags {
			flags = append(flags, flag)
		}

		slices.Sort(flags)

		// a large set is told by one digest of all its flags
		all := sha256.New()

		for _, flag := range flags {
			encoded, err := jsonv2.Marshal(set.Flags[flag], jsonkit.Wire(), jsonv2.Deterministic(true))
			require.NoError(t, err)

			sum := sha256.Sum256(encoded)

			all.Write([]byte(flag))
			all.Write(sum[:])

			if len(flags) <= listedFlags {
				fmt.Fprintf(out, "  flag %q %s\n", flag, hex.EncodeToString(sum[:8]))
			}
		}

		if len(flags) > listedFlags {
			fmt.Fprintf(out, "  all flags %s\n", hex.EncodeToString(all.Sum(nil)[:8]))
		}
	}
}

// Every flag file of the corpus, loaded cold and loaded as a reload of an earlier file, gives the answer that the
// golden files hold. The golden files were written by the code before the change that parses a changed file once, so
// a change of the load path that moves an accepted file, a refused one, an error text, a problem or a built flag fails
// here.
func TestLoadPath_Differential(t *testing.T) {
	t.Parallel()

	cases := corpus(t)
	slices.SortFunc(cases, func(a, b corpusCase) int { return cmp.Compare(a.name, b.name) })

	require.GreaterOrEqual(t, len(cases), 250, "the corpus is the hand made files and the documents and test files")

	for _, mode := range []struct {
		golden string
		reload bool
	}{{goldenCold, false}, {goldenReload, true}} {
		t.Run(strings.TrimSuffix(mode.golden, ".txt"), func(t *testing.T) {
			t.Parallel()

			results := make([]string, len(cases))

			// the group returns when its parallel cases have ended
			t.Run("cases", func(t *testing.T) {
				for i := range cases {
					t.Run(cases[i].name, func(t *testing.T) {
						t.Parallel()

						results[i] = outcomeOf(t, cases[i], mode.reload)
					})
				}
			})

			var out strings.Builder

			for i := range cases {
				fmt.Fprintf(&out, "== %s\n%s", cases[i].name, results[i])
			}

			fixture.Assert(t, fixtures, mode.golden, out.String())
		})
	}
}
