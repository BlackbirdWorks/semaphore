package flagdata_test

import (
	"bytes"
	jsonv2 "encoding/json/v2"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	toml "github.com/pelletier/go-toml/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/cmd/cli/linter"
	"github.com/blackbirdworks/semaphore/internal/relay/flagdata"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
	"github.com/blackbirdworks/semaphore/internal/relay/handler/semaphore"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
)

const (
	// specFixtures are the fixtures of the document format package; the test reads the flag files among them.
	specFixtures = "../../../flagspec/testdata/v1"
	// minPerFormat is the least number of documents of each format that the agreement test runs.
	minPerFormat = 60
)

// agreeDoc is one flag file in one format.
type agreeDoc struct {
	name   string
	format string
	body   string
}

// contentTypeOf is the content type of the validate route for a format.
func contentTypeOf(format string) string {
	switch format {
	case extJSON:
		return protocol.MIMEApplicationJSON
	case extTOML:
		return "application/toml"
	default:
		return "application/yaml"
	}
}

// strictOnlyYAML are YAML flag files that the parser of the relay reads and the strict reader of the document format
// refuses, or the other way: each one is a way for the validate route and the loader to disagree. Every one of them
// is written in the other formats as far as the format can hold it.
func strictOnlyYAML() []string {
	return []string{
		// a number as a key of the metadata, with an integer variation above int64
		"f:\n  variations: {a: 18446744073709551615}\n  metadata: {~: x}\n  defaultRule: {variation: a}\n",
		// the same number key with an ordinary variation
		"f:\n  variations: {a: 1}\n  metadata: {~: x}\n  defaultRule: {variation: a}\n",
		// a boolean as a key of the metadata
		"f:\n  variations: {a: 1}\n  metadata: {true: x}\n  defaultRule: {variation: a}\n",
		// a number as the key of a variation
		"f:\n  variations: {1: a, 2: b}\n  defaultRule: {variation: 1}\n",
		// a number as the name of a flag
		"1:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n",
		// an integer above int64 in the metadata
		"f:\n  variations: {a: 1}\n  metadata: {n: 18446744073709551615}\n  defaultRule: {variation: a}\n",
		// an integer above int64 in a nested variation value
		"f:\n  variations: {a: {n: 18446744073709551615}}\n  defaultRule: {variation: a}\n",
		// a list of integers above int64 as a variation
		"f:\n  variations: {a: [18446744073709551615]}\n  defaultRule: {variation: a}\n",
		// a flag that is not a mapping
		"f: 3\n",
		// a flag that is null
		"f:\n",
		// a null variation map
		"f:\n  variations:\n  defaultRule: {variation: a}\n",
		// an empty flag
		"f: {}\n",
		// an unknown field
		"f:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n  nope: 1\n",
		// the default rule names no variation and no percentage
		"f:\n  variations: {a: 1}\n  defaultRule: {}\n",
		// a variation key that is empty
		"f:\n  variations: {'': 1}\n  defaultRule: {variation: ''}\n",
		// a flag name that is empty
		"'':\n  variations: {a: 1}\n  defaultRule: {variation: a}\n",
		// a scheduled rollout with a date that is not a date
		"f:\n  variations: {a: 1, b: 2}\n  defaultRule: {variation: a}\n" +
			"  scheduledRollout:\n    - date: nope\n      variation: b\n",
		// a tag that is not a string
		"f:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n  trackEvents: maybe\n",
		// the flag is a list
		"- f\n",
		// a negative percentage
		"f:\n  variations: {a: 1, b: 2}\n  defaultRule:\n    percentage: {a: -10, b: 110}\n",
		// a float that overflows
		"f:\n  variations: {a: 1e999}\n  defaultRule: {variation: a}\n",
		// a percentage whose keys are the words false and true, which YAML reads as booleans
		"f:\n  variations: {Default: 0, 'False': 1, 'True': 2}\n  targeting:\n    - query: key eq \"k\"\n" +
			"      percentage: {False: 0, True: 100}\n  defaultRule: {variation: Default}\n",
		// a deep metadata
		"f:\n  variations: {a: 1}\n  metadata: {m: {1: {2: x}}}\n  defaultRule: {variation: a}\n",
	}
}

// asFormat writes a YAML text in a format, "" when the format cannot hold it.
func asFormat(text, format string) string {
	if format == extYAML {
		return text
	}

	var tree any

	err := yaml.Unmarshal([]byte(text), &tree)
	if err != nil {
		return ""
	}

	if format == extJSON {
		out, jerr := jsonv2.Marshal(tree, jsonkit.Wire(), jsonv2.Deterministic(true))
		if jerr != nil {
			return ""
		}

		return string(out)
	}

	var out bytes.Buffer

	if toml.NewEncoder(&out).Encode(tree) != nil {
		return ""
	}

	return out.String()
}

// specFlagFiles are the flag files of the fixtures of the document format, each in the three formats.
func specFlagFiles(t *testing.T) []agreeDoc {
	t.Helper()

	var docs []agreeDoc

	for _, dir := range []string{"invalid", "valid", "forward-compatible"} {
		files, err := filepath.Glob(filepath.Join(specFixtures, dir, "flags-*"))
		require.NoError(t, err)

		for _, file := range files {
			if strings.HasSuffix(file, ".error") {
				continue
			}

			raw, readErr := os.ReadFile(file)
			require.NoError(t, readErr)

			ext := strings.TrimPrefix(filepath.Ext(file), ".")
			stem := dir + "-" + strings.TrimSuffix(filepath.Base(file), filepath.Ext(file))
			docs = append(docs, agreeDoc{name: stem + "." + ext, format: ext, body: string(raw)})

			if ext != extYAML {
				continue
			}

			for _, format := range []string{extJSON, extTOML} {
				body := asFormat(string(raw), format)
				if body != "" {
					docs = append(docs, agreeDoc{name: stem + "." + format, format: format, body: body})
				}
			}
		}
	}

	return docs
}

// agreeDocs are the flag files that the agreement test runs: the single flag files of the corpus of the load path,
// the flag files of the fixtures of the document format and the ones above.
func agreeDocs(t *testing.T) []agreeDoc {
	t.Helper()

	var docs []agreeDoc

	for _, tcase := range corpusCases(t) {
		if len(tcase.files) != 1 || tcase.files[0].kind != flagsource.FileFlags {
			continue
		}

		ext := strings.TrimPrefix(filepath.Ext(tcase.files[0].key), ".")
		if ext == extYAML || ext == extJSON || ext == extTOML {
			docs = append(docs, agreeDoc{name: "corpus-" + tcase.name, format: ext, body: tcase.files[0].body})
		}
	}

	docs = append(docs, specFlagFiles(t)...)

	for i, text := range strictOnlyYAML() {
		for _, format := range []string{extYAML, extJSON, extTOML} {
			body := asFormat(text, format)
			if body != "" {
				name := "strict-" + format + "-" + strconv.Itoa(i)
				docs = append(docs, agreeDoc{name: name, format: format, body: body})
			}
		}
	}

	slices.SortFunc(docs, func(a, b agreeDoc) int { return strings.Compare(a.name, b.name) })

	return docs
}

// loaderAccepts tells whether the loader of the relay serves the flag file.
func loaderAccepts(t *testing.T, doc *agreeDoc) bool {
	t.Helper()

	tcase := corpusCase{
		name:  doc.name,
		files: []corpusFile{{key: "flags/c." + doc.format, body: doc.body, kind: flagsource.FileFlags}},
	}

	cons := flagdata.New(&flagdata.Config{Applier: &recorder{}, Now: newFakeClock().Now})
	event := eventOf(&tcase, func(file *corpusFile) string { return file.body })
	cons.Handle(t.Context(), &event)

	end := pass(diffSetKey)
	cons.Handle(t.Context(), &end)

	return len(cons.Status().Invalid) == 0
}

// routeSaysValid tells whether the validate route answers that the flag file is valid.
func routeSaysValid(t *testing.T, doc *agreeDoc) bool {
	t.Helper()

	metrics, err := metric.NewMetrics()
	require.NoError(t, err)

	ctrl := semaphore.NewValidateFlags("v", metrics, semaphore.ValidateFlagsLimits{})
	rec := httptest.NewRecorder()
	req := httptest.NewRequestWithContext(
		t.Context(), http.MethodPost, "/admin/v1/flags/validate", strings.NewReader(doc.body),
	)
	req.Header.Set(protocol.HeaderContentType, contentTypeOf(doc.format))

	err = ctrl.Handler(rec, req)
	if err != nil {
		return false
	}

	var got semaphore.FlagValidationResponse
	require.NoError(t, jsonv2.Unmarshal(rec.Body.Bytes(), &got, jsonkit.Lenient()))

	return got.Valid
}

// lintSaysValid tells whether the lint command finds no error in the flag file.
func lintSaysValid(doc *agreeDoc) bool {
	lint := linter.Linter{
		ReadFile:    func(string) ([]byte, error) { return []byte(doc.body), nil },
		InputFile:   "flags." + doc.format,
		InputFormat: doc.format,
	}

	return len(lint.Lint()) == 0
}

// No flag file is valid for the validate route and for lint and refused by the loader of the relay: validation and
// serving agree. The reverse, a file that validation refuses and the loader serves, is not tested.
func TestValidate_NeverAcceptsWhatTheLoaderRefuses(t *testing.T) {
	t.Parallel()

	docs := agreeDocs(t)

	perFormat := map[string]int{}
	for i := range docs {
		perFormat[docs[i].format]++
	}

	for _, format := range []string{extYAML, extJSON, extTOML} {
		assert.GreaterOrEqual(t, perFormat[format], minPerFormat, format)
	}

	for i := range docs {
		doc := docs[i]

		t.Run(doc.name, func(t *testing.T) {
			t.Parallel()

			if loaderAccepts(t, &doc) {
				return
			}

			assert.False(t, routeSaysValid(t, &doc), "the validate route says valid, the loader refuses")
			assert.False(t, lintSaysValid(&doc), "lint says valid, the loader refuses")
		})
	}
}

// A file that ParseConfig reads and the strict reader of the document format refuses is reported with the message
// of the strict reader, by the validate route and by lint, and the loader does not serve it.
func TestValidate_StrictReaderFailureIsReported(t *testing.T) {
	t.Parallel()

	const (
		nullKey = "f:\n  variations: {a: 18446744073709551615}\n  metadata: {~: x}\n  defaultRule: {variation: a}\n"
		wantText   = "the relay refuses the file"
	)

	doc := agreeDoc{name: "null metadata key", format: extYAML, body: nullKey}

	assert.False(t, loaderAccepts(t, &doc))
	assert.False(t, routeSaysValid(t, &doc))

	lint := linter.Linter{
		ReadFile:    func(string) ([]byte, error) { return []byte(doc.body), nil },
		InputFile:   "flags.yaml",
		InputFormat: extYAML,
	}

	errs := lint.Lint()
	require.Len(t, errs, 1)
	assert.ErrorContains(t, errs[0], wantText)
}

// The example flag file of the repository has percentage keys that YAML reads as booleans: the loader of the relay
// reads them by their text and serves the file, so lint and the validate route say it is valid.
func TestValidate_ExampleFlagFileIsServedByTheLoader(t *testing.T) {
	t.Parallel()

	raw, err := os.ReadFile("../../../testdata/flag-config.yaml")
	require.NoError(t, err)

	doc := agreeDoc{name: "flag-config.yaml", format: extYAML, body: string(raw)}

	assert.True(t, loaderAccepts(t, &doc))
	assert.True(t, routeSaysValid(t, &doc))
	assert.True(t, lintSaysValid(&doc))
}
