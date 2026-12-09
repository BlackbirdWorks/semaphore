package flagdata_test

import (
	"bytes"
	"embed"
	jsonv2 "encoding/json/v2"
	"fmt"
	"path"
	"slices"
	"strconv"
	"strings"
	"testing"

	toml "github.com/pelletier/go-toml/v2"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// corpusFS holds the flag files and segments files that the differential test reads in the three formats: each file
// is written in YAML and is converted to JSON and to TOML by the test, so that the files stay small.
//
//go:embed testdata/corpus
var corpusFS embed.FS

const (
	corpusDir = "testdata/corpus"
	extYAML   = "yaml"
	extJSON   = "json"
	extTOML   = "toml"
	// yamlOnly is the prefix of the corpus files that TOML cannot hold (a null).
	yamlOnly = "y-"

	goodFlag = "f:\n  variations: {a: 1, b: 2}\n  defaultRule: {variation: a}\n"
	otherFlg = "g:\n  variations: {a: true, b: false}\n  defaultRule: {variation: b}\n"
	oneFlag  = "  variations: {a: 1}\n  defaultRule: {variation: a}\n"
	// deepest is how deep the YAML library lets a flow collection nest.
	deepest = 10000
)

// corpusFile is one flag file or segments file of a flag set file of a case.
type corpusFile struct {
	key  string
	body string
	// earlier, when set, is the earlier revision of the file that the revision test loads first: the same file with
	// some of its flags changed, so that the others are the same texts as before.
	earlier string
	kind    flagsource.FileKind
}

// corpusCase is one flag set file with the files that it names.
type corpusCase struct {
	name  string
	files []corpusFile
	// maxBytes is the ceiling of all the objects of a generation; zero is the default.
	maxBytes int64
	// heldTreeBytes is [flagdata.Config.HeldTreeBytes]; zero is the default.
	heldTreeBytes int
	// public leaves the flag set without an API key.
	public bool
}

func single(name, ext, body string) corpusCase {
	return corpusCase{name: name, files: []corpusFile{{key: "flags/c." + ext, body: body, kind: flagsource.FileFlags}}}
}

// reloaded is a case whose revision test loads first the same flags with one in a hundred of them changed.
func reloaded(tcase corpusCase, earlier string) corpusCase {
	tcase.files[0].earlier = earlier

	return tcase
}

func flagsFile(key, body string) corpusFile {
	return corpusFile{key: key, body: body, kind: flagsource.FileFlags}
}

func nested(open, shut string, depth int) string {
	return strings.Repeat(open, depth) + strings.Repeat(shut, depth)
}

// shapedFlags is a YAML flag file of 3,000 flags, the first changed of which track events.
func shapedFlags(changed int) string {
	const count = 3000

	var text strings.Builder

	for i := range count {
		fmt.Fprintf(&text, "flag-%d:\n  trackEvents: %t\n  variations: {A: true, B: false}\n", i, i < changed)

		switch i % 3 {
		case 0:
			_, _ = text.WriteString("  defaultRule: {variation: A}\n")
		case 1:
			fmt.Fprintf(
				&text,
				"  targeting:\n    - {query: 'key eq \"user-%d\"', variation: A}\n  defaultRule: {variation: B}\n",
				i,
			)
		default:
			_, _ = text.WriteString("  defaultRule: {percentage: {A: 50, B: 50}}\n")
		}
	}

	return text.String()
}

func deepBlock(depth int) string {
	var text strings.Builder

	_, _ = text.WriteString("f:\n  variations:\n    a:\n")

	for i := range depth {
		_, _ = text.WriteString(strings.Repeat(" ", 6+2*i) + "k:\n")
	}

	_, _ = text.WriteString(strings.Repeat(" ", 6+2*depth) + "1\n  defaultRule: {variation: a}\n")

	return text.String()
}

// oddFiles are the odd and the malformed flag files that no corpus file holds, in one data file for each format: a
// line is the name of the case and the text of the file as a Go quoted string.
//
//go:embed testdata/odd
var oddFS embed.FS

// oddCases reads the odd files of a format.
func oddCases(t *testing.T, ext string) []corpusCase {
	t.Helper()

	raw, err := oddFS.ReadFile("testdata/odd/" + ext + ".txt")
	require.NoError(t, err)

	var cases []corpusCase

	for line := range strings.Lines(string(raw)) {
		name, quoted, found := strings.Cut(strings.TrimSuffix(line, "\n"), " ")
		require.True(t, found, line)

		body, unquoteErr := strconv.Unquote(quoted)
		require.NoError(t, unquoteErr, name)

		cases = append(cases, single(ext+"-"+name, ext, body))
	}

	return cases
}

// bigCases are the odd flag files that are too large, or too repetitive, to be a line of a data file.
func bigCases() []corpusCase {
	const (
		head = "f:\n  variations: {a: "
		tail = "}\n  defaultRule: {variation: a}\n"
		jhd  = `{"f": {"variations": {"a": `
		jtl  = `}, "defaultRule": {"variation": "a"}}}`
	)

	return []corpusCase{
		single("yaml-long-string", extYAML, head+"\""+strings.Repeat("x", 1<<20)+"\""+tail),
		single("yaml-long-comment", extYAML, "# "+strings.Repeat("c", 1<<16)+"\n"+goodFlag),
		single("yaml-key-long", extYAML, strings.Repeat("k", 4096)+":\n"+oneFlag),
		reloaded(single("yaml-many-flags", extYAML, shapedFlags(0)), shapedFlags(30)),
		single("yaml-flow-depth-ok", extYAML, head+nested("[", "]", 400)+tail),
		single("yaml-flow-depth-limit", extYAML, head+nested("[", "]", deepest-3)+tail),
		single("yaml-flow-depth-over", extYAML, head+nested("[", "]", deepest+10)+tail),
		single("yaml-map-depth-limit", extYAML, head+nested("{x: ", "}", deepest-3)+"1"+tail),
		single("yaml-block-depth", extYAML, deepBlock(300)),
		single("json-long-string", extJSON, jhd+`"`+strings.Repeat("x", 1<<20)+`"`+jtl),
		reloaded(single("json-many-flags", extJSON, jsonOf(shapedFlags(0))), jsonOf(shapedFlags(30))),
		single("json-depth-ok", extJSON, jhd+nested("[", "]", 400)+jtl),
		single("json-depth-limit", extJSON, jhd+nested("[", "]", deepest-3)+jtl),
		single("json-depth-over", extJSON, jhd+nested("[", "]", deepest+10)+jtl),
		reloaded(single("toml-many-flags", extTOML, tomlOf(shapedFlags(0))), tomlOf(shapedFlags(30))),
		single("yml-extension", "yml", goodFlag),
	}
}

// segmentsDoc is a segments file of one static segment, in YAML or JSON.
func segmentsDoc(key, members string) corpusFile {
	body := "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: beta, " + members + "}\n"
	if strings.HasSuffix(key, extJSON) {
		body = jsonOf(body)
	}

	return corpusFile{key: key, body: body, kind: flagsource.FileSegments}
}

// setCases are flag set files that name several files, one of which is odd.
func setCases() []corpusCase {
	const (
		queryBeta = "q:\n  variations: {on: true, off: false}\n  targeting:\n" +
			"    - {query: 'segment(\"beta\")', variation: on}\n  defaultRule: {variation: off}\n"
		toml2    = "[h]\n[h.variations]\na = 1\n[h.defaultRule]\nvariation = \"a\"\n"
		overlap  = "f:\n  variations: {a: 9}\n  defaultRule: {variation: a}\n"
		badFlag  = "g:\n  variations: {a: 1}\n  defaultRule: {variation: zz}\n"
		keyA     = "flags/a.yaml"
		keyB     = "flags/b.yaml"
		keyC     = "flags/c.toml"
		bJSON    = "flags/b.json"
		limitPad = 700
	)

	good, other := flagsFile(keyA, goodFlag), flagsFile(keyB, otherFlg)
	query := flagsFile(keyA, queryBeta)
	sizeOf := int64(len(goodFlag))

	return []corpusCase{
		{name: "set-two-good", files: []corpusFile{good, other}},
		{name: "set-second-bad-yaml", files: []corpusFile{good, flagsFile(keyB, "g: [\n")}},
		{name: "set-first-bad-yaml", files: []corpusFile{flagsFile(keyA, "g: [\n"), flagsFile(keyB, goodFlag)}},
		{name: "set-second-bad-flag", files: []corpusFile{good, flagsFile(keyB, badFlag)}},
		{name: "set-same-flag-twice", files: []corpusFile{good, flagsFile(keyB, overlap)}},
		{name: "set-same-flag-twice-public", public: true, files: []corpusFile{good, flagsFile(keyB, overlap)}},
		{
			name:  "set-three-formats",
			files: []corpusFile{good, flagsFile(bJSON, jsonOf(otherFlg)), flagsFile(keyC, toml2)},
		},
		{name: "set-same-bytes-two-keys", files: []corpusFile{good, flagsFile(keyB, goodFlag)}},
		{name: "set-with-segments", files: []corpusFile{query, segmentsDoc("segments/s.yaml", "members: [a]")}},
		{name: "set-with-segments-json", files: []corpusFile{query, segmentsDoc("segments/s.json", "members: [a]")}},
		{
			name:  "set-segments-bad",
			files: []corpusFile{query, segmentsDoc("segments/s.yaml", "connection: x, members: [a]")},
		},
		{name: "set-segment-missing", files: []corpusFile{query}},
		{name: "set-bad-extension", files: []corpusFile{flagsFile("flags/a.txt", goodFlag)}},
		{name: "set-no-extension", files: []corpusFile{flagsFile("flags/a", goodFlag)}},
		{name: "set-limit-ok", maxBytes: sizeOf + 4096, files: []corpusFile{good}},
		{name: "set-limit-over", maxBytes: 64, files: []corpusFile{flagsFile(keyA, goodFlag+otherFlg)}},
		{name: "set-limit-two-files", maxBytes: sizeOf + limitPad, files: []corpusFile{good, other}},
	}
}

// corpusFileCases are the files of the corpus, each in its own format and in the other two.
func corpusFileCases(t *testing.T) []corpusCase {
	t.Helper()

	entries, err := corpusFS.ReadDir(corpusDir)
	require.NoError(t, err)

	var cases []corpusCase

	for _, entry := range entries {
		name := entry.Name()
		raw, readErr := corpusFS.ReadFile(path.Join(corpusDir, name))
		require.NoError(t, readErr)

		kind := flagsource.FileFlags
		dir := "flags/"

		if strings.Contains(name, "segments-") {
			kind, dir = flagsource.FileSegments, "segments/"
		}

		stem := strings.TrimSuffix(name, path.Ext(name))
		files := map[string]string{extYAML: string(raw)}

		if !strings.HasPrefix(name, yamlOnly) {
			files[extJSON], files[extTOML] = jsonOf(string(raw)), tomlOf(string(raw))
		}

		for ext, body := range files {
			cases = append(cases, corpusCase{
				name:  stem + "." + ext,
				files: []corpusFile{{key: dir + "c." + ext, body: body, kind: kind}},
			})
		}
	}

	return cases
}

// corpusCases lists every case of the differential test, sorted by name.
func corpusCases(t *testing.T) []corpusCase {
	t.Helper()

	cases := slices.Concat(
		bigCases(),
		oddCases(t, extYAML),
		oddCases(t, extJSON),
		oddCases(t, extTOML),
		setCases(),
		corpusFileCases(t),
	)
	slices.SortFunc(cases, func(a, b corpusCase) int { return strings.Compare(a.name, b.name) })

	for i := 1; i < len(cases); i++ {
		require.NotEqual(t, cases[i-1].name, cases[i].name)
	}

	return cases
}

// jsonOf writes a YAML flag file as JSON.
func jsonOf(text string) string {
	var tree any

	err := yaml.Unmarshal([]byte(text), &tree)
	if err != nil {
		panic("corpus: " + err.Error())
	}

	out, err := jsonv2.Marshal(tree, jsonkit.Wire(), jsonv2.Deterministic(true))
	if err != nil {
		panic("corpus: " + err.Error())
	}

	return string(out)
}

// tomlOf writes a YAML flag file as TOML.
func tomlOf(text string) string {
	var tree any

	err := yaml.Unmarshal([]byte(text), &tree)
	if err != nil {
		panic("corpus: " + err.Error())
	}

	var out bytes.Buffer

	err = toml.NewEncoder(&out).Encode(tree)
	if err != nil {
		panic("corpus: " + err.Error())
	}

	return out.String()
}

// baseFile is the file that a reload starts from, in the format and of the kind of the file at key.
func baseFile(file *corpusFile) string {
	ext := strings.TrimPrefix(path.Ext(file.key), ".")

	if file.kind == flagsource.FileSegments {
		switch ext {
		case extJSON:
			return `{"apiVersion": "semaphore/v1", "kind": "Segments", "segments": [{"name": "base", "members": ["x"]}]}`
		default:
			return "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: base, members: [x]}\n"
		}
	}

	switch ext {
	case extJSON:
		return `{"base": {"variations": {"a": 1}, "defaultRule": {"variation": "a"}}}`
	case extTOML:
		return "[base]\n[base.variations]\na = 1\n[base.defaultRule]\nvariation = \"a\"\n"
	default:
		return "base:\n" + oneFlag
	}
}
