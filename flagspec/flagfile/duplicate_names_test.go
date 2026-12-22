package flagfile_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/pelletier/go-toml/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec/flagfile"
	"github.com/blackbirdworks/semaphore/pkgs/yamlsafe"
)

const (
	brokenYAML    = "a: ["
	brokenTOML    = "a = "
	wantRepeatTwo = "duplicate flag name, the flag is written twice (repeated at line 2)"
	formatJSON    = "json"
	formatYAML    = "yaml"
	formatTOML    = "toml"
)

const flagKey = "flag"

type wantDuplicate struct {
	flag    string
	message string
}

func TestDuplicateNames(t *testing.T) {
	t.Parallel()

	const (
		jsonVariations = `"variations":{"a":1,"b":2}`
		yamlVariations = "  variations: {a: 1, b: 2}\n"
	)

	tests := []struct {
		name   string
		format string
		body   string
		want   []wantDuplicate
	}{
		// JSON: the decoder keeps the last definition, the strict pass names the first repeat
		{
			name: "json flag name twice", format: formatJSON,
			body: `{"f":{` + jsonVariations + `,"defaultRule":{"variation":"a"}},"f":{}}`,
			want: []wantDuplicate{{"f", "duplicate flag name, the flag is written twice (repeated at byte offset 66)"}},
		},
		{
			name: "json depth 1, defaultRule twice", format: formatJSON,
			body: `{"f":{` + jsonVariations + `,"defaultRule":{"variation":"a"},"defaultRule":{"variation":"b"}}}`,
			want: []wantDuplicate{{"f", "duplicate name in field f.defaultRule (repeated at byte offset 65)"}},
		},
		{
			name: "json depth 2, variation twice", format: formatJSON,
			body: `{"f":{"variations":{"a":1,"a":2,"b":3}}}`,
			want: []wantDuplicate{{"f", "duplicate name in field f.variations.a (repeated at byte offset 26)"}},
		},
		{
			name: "json depth 2, metadata key twice", format: formatJSON,
			body: `{"f":{"metadata":{"k":1,"k":2}}}`,
			want: []wantDuplicate{{"f", "duplicate name in field f.metadata.k (repeated at byte offset 24)"}},
		},
		{
			name:   "json depth 3, rule field twice",
			format: formatJSON,
			body:   `{"f":{"defaultRule":{"percentage":{"a":1,"a":2}}}}`,
			want: []wantDuplicate{
				{"f", "duplicate name in field f.defaultRule.percentage.a (repeated at byte offset 41)"},
			},
		},
		{
			name: "json depth 4, field of a targeting entry", format: formatJSON,
			body: `{"f":{"targeting":[{"name":"r","variation":"a","name":"s"}]}}`,
			want: []wantDuplicate{{"f", "duplicate name in field f.targeting.0.name (repeated at byte offset 47)"}},
		},
		{
			name: "json same name in two variations objects is not a duplicate", format: formatJSON,
			body: `{"f":{"variations":{"a":1,"b":2},"metadata":{"a":1}},"g":{"variations":{"a":1,"b":2}}}`,
		},
		{
			name: "json names that differ by case are one name", format: formatJSON,
			body: `{"f":{"defaultrule":{"variation":"a"},"defaultRule":{"variation":"b"}}}`,
			want: []wantDuplicate{{"f", "duplicate name in field f.defaultRule (repeated at byte offset 38)"}},
		},
		{
			name: "json names that differ by an underscore are one name", format: formatJSON,
			body: `{"f":{"default_rule":{"variation":"a"},"defaultRule":{"variation":"b"}}}`,
			want: []wantDuplicate{{"f", "duplicate name in field f.defaultRule (repeated at byte offset 39)"}},
		},
		{
			name: "json flag keys that differ by case are two flags", format: formatJSON,
			body: `{"f":{},"F":{}}`,
		},
		{name: "json syntax error is not a duplicate", format: formatJSON, body: `{"f":`},
		{
			name: "json syntax error after a repeated name is not a duplicate", format: formatJSON,
			body: `{"f":{},"f":{},`,
		},
		{name: "json type error is not a duplicate", format: formatJSON, body: `[1]`},
		// YAML: the node tree, every repeat is listed, with the line
		{
			name: "yaml flag name twice", format: formatYAML,
			body: "f:\n" + yamlVariations + "f:\n" + yamlVariations,
			want: []wantDuplicate{{"f", "duplicate flag name, the flag is written twice (repeated at line 3)"}},
		},
		{
			name: "yaml depth 1, defaultRule twice", format: formatYAML,
			body: "f:\n  defaultRule: {variation: a}\n  defaultRule: {variation: b}\n",
			want: []wantDuplicate{{"f", "duplicate name in field f.defaultRule (repeated at line 3)"}},
		},
		{
			name: "yaml depth 2, variation twice", format: formatYAML,
			body: "f:\n  variations:\n    a: 1\n    a: 2\n",
			want: []wantDuplicate{{"f", "duplicate name in field f.variations.a (repeated at line 4)"}},
		},
		{
			name: "yaml depth 3, rule field twice", format: formatYAML,
			body: "f:\n  defaultRule:\n    percentage:\n      a: 1\n      a: 2\n",
			want: []wantDuplicate{{"f", "duplicate name in field f.defaultRule.percentage.a (repeated at line 5)"}},
		},
		{
			name: "yaml metadata key twice and a targeting entry key twice", format: formatYAML,
			body: "f:\n  metadata:\n    k: 1\n    k: 2\n  targeting:\n    - name: r\n      name: s\n",
			want: []wantDuplicate{
				{"f", "duplicate name in field f.metadata.k (repeated at line 4)"},
				{"f", "duplicate name in field f.targeting.0.name (repeated at line 7)"},
			},
		},
		{
			name: "yaml two flags with a repeat each", format: formatYAML,
			body: "a:\n  x: 1\n  x: 2\nb:\n  y: 1\n  y: 2\n",
			want: []wantDuplicate{
				{"a", "duplicate name in field a.x (repeated at line 3)"},
				{"b", "duplicate name in field b.y (repeated at line 6)"},
			},
		},
		{
			name: "yaml names that differ by case are two names", format: formatYAML,
			body: "f:\n  defaultrule: {variation: a}\n  defaultRule: {variation: b}\n",
		},
		{
			name: "yaml merge key and anchor are not duplicates", format: formatYAML,
			body: "base: &b\n  variations: {a: 1, b: 2}\n  defaultRule: {variation: a}\n" +
				"f:\n  <<: *b\n  defaultRule: {variation: b}\ng:\n  <<: [*b]\n  variations: {a: 3, b: 4}\n" +
				"h: *b\n",
		},
		{
			name: "yaml keys of two tags with one text are one key", format: formatYAML,
			body: "f:\n  1: a\n  \"1\": b\n",
			want: []wantDuplicate{{"f", "duplicate name in field f.1 (repeated at line 3)"}},
		},
		{
			name: "yaml null keys written two ways are accepted, as the reader accepts them", format: formatYAML,
			body: "f:\n  metadata: {~: 1, null: 2}\n",
		},
		{
			name: "yaml null keys at the root are accepted, as the reader accepts them", format: formatYAML,
			body: "? \n: 1\n~: 2\nnull: 3\n",
		},
		{name: "yaml empty", format: formatYAML, body: ""},
		{name: "yaml syntax error", format: formatYAML, body: brokenYAML},
		{
			name: "yaml key in a list of flags is a scalar entry", format: formatYAML,
			body: "f:\n  ? [a, b]\n  : 1\n  ? [a, b]\n  : 2\n",
		},
		{name: "yaml legacy format name", format: "YML", body: "f: {a: 1}\nf: {a: 2}\n", want: []wantDuplicate{
			{"f", wantRepeatTwo},
		}},
		// TOML: the decoder refuses the repeat, the parser of the library gives the path
		{
			name: "toml flag keys that differ by case are two flags", format: formatTOML,
			body: "[f]\ndisable = true\n[F]\ndisable = false\n",
		},
		{
			name: "toml table twice", format: formatTOML,
			body: "[f]\n[f.variations]\na=1\n[f]\n",
			want: []wantDuplicate{{"f", "duplicate flag name, the flag is written twice (repeated at line 4)"}},
		},
		{
			name: "toml depth 1, defaultRule table twice", format: formatTOML,
			body: "[f.defaultRule]\nvariation=\"a\"\n[f.defaultRule]\nvariation=\"b\"\n",
			want: []wantDuplicate{{"f", "duplicate name in field f.defaultRule (repeated at line 3)"}},
		},
		{
			name: "toml depth 2, variation twice", format: formatTOML,
			body: "[f.variations]\na=1\na=2\n",
			want: []wantDuplicate{{"f", "duplicate name in field f.variations.a (repeated at line 3)"}},
		},
		{
			name: "toml depth 3, rule field twice", format: formatTOML,
			body: "[f.defaultRule.percentage]\na=1\n# comment\na=2\n",
			want: []wantDuplicate{{"f", "duplicate name in field f.defaultRule.percentage.a (repeated at line 4)"}},
		},
		{
			name: "toml dotted key twice", format: formatTOML,
			body: "f.metadata.k=1\nf.metadata.k=2\n",
			want: []wantDuplicate{{"f", "duplicate name in field f.metadata.k (repeated at line 2)"}},
		},
		{
			name: "toml key twice in an inline table", format: formatTOML,
			body: "f = { metadata = { k = 1, k = 2 } }\n",
			want: []wantDuplicate{{"f", "duplicate name in field f.metadata.k (repeated at line 1)"}},
		},
		{
			name: "toml key twice in an inline table below a table", format: formatTOML,
			body: "[f.defaultRule]\npercentage = { a = 1, a = 2 }\n",
			want: []wantDuplicate{{"f", "duplicate name in field f.defaultRule.percentage.a (repeated at line 2)"}},
		},
		{
			name: "toml table redefined as an inline table without a repeat inside", format: formatTOML,
			body: "a = 1\na = { x = 1 }\n",
			want: []wantDuplicate{{"a", wantRepeatTwo}},
		},
		{
			name: "toml key redefined as an array", format: formatTOML,
			body: "a = 1\na = [1, 2]\n",
			want: []wantDuplicate{{"a", wantRepeatTwo}},
		},
		{
			name: "toml repeat inside an array of inline tables", format: formatTOML,
			body: "a = [\n {k=1,k=2}\n]\n",
			want: []wantDuplicate{{"a", "duplicate name in field a.k (repeated at line 1)"}},
		},
		{
			name: "toml array of tables is a list, not a duplicate", format: formatTOML,
			body: "[f]\n[[f.targeting]]\nname=\"a\"\n[[f.targeting]]\nname=\"b\"\n",
		},
		{name: "toml syntax error", format: formatTOML, body: brokenTOML},
		{name: "toml empty", format: formatTOML, body: ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			errs := flagfile.DuplicateNames([]byte(tt.body), tt.format)

			var got []wantDuplicate
			for _, flagErr := range errs {
				got = append(got, wantDuplicate{flagErr.Flag, flagErr.Err.Error()})
			}

			assert.Equal(t, tt.want, got)
		})
	}
}

func TestDuplicateNames_NamesAreCleaned(t *testing.T) {
	t.Parallel()

	const dirty = "a\\nb\\u0007c"

	body := `{"` + dirty + `":{"x":1,"x":2}}`

	errs := flagfile.DuplicateNames([]byte(body), formatJSON)
	require.Len(t, errs, 1)
	assert.Equal(t, "a b c", errs[0].Flag)
	assert.Equal(t, "duplicate name in field a b c.x (repeated at byte offset 22)", errs[0].Err.Error())
	assert.Equal(t, "invalid flag a b c: duplicate name in field a b c.x (repeated at byte offset 22)", errs[0].Error())
}

func TestDuplicateNames_LongPathIsCut(t *testing.T) {
	t.Parallel()

	long := make([]byte, 300)
	for i := range long {
		long[i] = 'n'
	}

	body := `{"f":{"` + string(long) + `":{"x":1,"x":2}}}`

	errs := flagfile.DuplicateNames([]byte(body), formatJSON)
	require.Len(t, errs, 1)

	message := errs[0].Err.Error()
	assert.Less(t, len([]rune(message)), 260)
	assert.Contains(t, message, "…")
}

func TestDuplicateNameError_Error(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		want string
		err  flagfile.DuplicateNameError
	}{
		{"no position", "duplicate name in field f.a", flagfile.DuplicateNameError{Path: []string{"f", "a"}}},
		{"no path", "duplicate flag name, the flag is written twice", flagfile.DuplicateNameError{}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, tt.err.Error())
		})
	}
}

func TestParseProblem(t *testing.T) {
	t.Parallel()

	const (
		jsonBadFlag = `{"g":{"variations":{"a":1,"b":2},"defaultRule":{"variation":"a"},"metadata":{"x":1,"x":2}},` +
			`"h":{"variations":5}}`
		yamlBadFlag = "g:\n  metadata: {x: 1}\n  metadata: {x: 2}\nh:\n  variations: 5\n"
		wantYAML    = "could not parse file (yaml): decoding the flags: yaml: unmarshal errors: " +
			"flag \"h\": line 5: cannot unmarshal !!int `5` into map[string]*interface {}"
	)

	tests := []struct {
		name       string
		format     string
		body       string
		wantErr    string
		wantRepeat int
	}{
		{name: "json: the repeat and the type error", format: formatJSON, body: jsonBadFlag, wantRepeat: 1,
			wantErr: "could not parse file (json): decoding the flags: "},
		{name: "yaml: the repeat and the type error", format: formatYAML, body: yamlBadFlag, wantRepeat: 1,
			wantErr: wantYAML},
		{name: "yaml: two other failures are on one line", format: formatYAML,
			body: "g:\n  x: 1\n  x: 2\nh:\n  variations: 5\nk:\n  variations: 6\n", wantRepeat: 1,
			wantErr: "unmarshal errors: flag \"h\": line 5: cannot unmarshal !!int `5` into map[string]*interface {} " +
				"flag \"k\": line 7: cannot unmarshal !!int `6` into map[string]*interface {}"},
		{name: "yaml: the repeat alone", format: formatYAML, body: "g:\n  x: 1\n  x: 2\n", wantRepeat: 1},
		{name: "toml: the repeat is the failure", format: formatTOML, body: "[g]\n[g]\n", wantRepeat: 1},
		{name: "toml: no repeat, the failure stays", format: formatTOML, body: brokenTOML,
			wantErr: "could not parse file (toml): decoding the flags: "},
		{name: "yaml: no repeat, the failure stays", format: formatYAML, body: "h:\n  variations: 5\n",
			wantErr: "could not parse file (yaml): decoding the flags: yaml: unmarshal errors: flag \"h\": line 2: "},
		{name: "a file that parses", format: formatYAML, body: "g:\n  x: 1\n"},
		{name: "yaml syntax error with no repeat", format: formatYAML, body: brokenYAML,
			wantErr: "could not parse file (yaml): decoding the flags: yaml: line 1: "},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, parseErr := flagfile.ParseConfig([]byte(tt.body), tt.format)
			duplicates := flagfile.DuplicateNames([]byte(tt.body), tt.format)
			assert.Len(t, duplicates, tt.wantRepeat)

			got := flagfile.ParseProblem(parseErr, tt.format, duplicates)
			if tt.wantErr == "" {
				assert.NoError(t, got)

				return
			}

			require.Error(t, got)
			assert.Contains(t, got.Error(), tt.wantErr)
			assert.NotContains(t, got.Error(), "\n")
			assert.NotContains(t, got.Error(), "already defined")
		})
	}
}

// The detection of a TOML repeat reads the text of the library's refusal. If a new version words it differently, a
// file that repeats a name gets the plain library error (a 400, and the parse error of the linter) instead of a
// repeat: this test fails first, so the wording is looked at when the library is upgraded.
func TestDuplicateNames_TOMLRefusalWording(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		body     string
		wantText string
	}{
		{name: "a key twice", body: "[f.variations]\na=1\na=2\n", wantText: "toml: key a is already defined"},
		{name: "a table twice", body: "[f]\n[f]\n", wantText: "toml: table f already exists"},
		{
			name:     "a key twice in an inline table",
			body:     "f = {a = 1, a = 2}\n",
			wantText: "toml: key a is already defined",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var out map[string]any

			err := toml.Unmarshal([]byte(tt.body), &out)
			require.Error(t, err)
			assert.Equal(t, tt.wantText, err.Error())
			assert.Len(t, flagfile.DuplicateNames([]byte(tt.body), formatTOML), 1)
		})
	}
}

// Every flag file of the repository that is meant to be valid must not report a duplicate name.
func TestDuplicateNames_ValidFixtures(t *testing.T) {
	t.Parallel()

	formats := map[string]string{".yaml": formatYAML, ".yml": formatYAML, ".json": formatJSON, ".toml": formatTOML}

	var files []string

	for ext := range formats {
		found, err := filepath.Glob(filepath.Join("..", "..", "testdata", "flag-config*"+ext))
		require.NoError(t, err)

		files = append(files, found...)
	}

	require.NotEmpty(t, files)

	for _, file := range files {
		t.Run(filepath.Base(file), func(t *testing.T) {
			t.Parallel()

			data, err := os.ReadFile(file)
			require.NoError(t, err)

			assert.Empty(t, flagfile.DuplicateNames(data, formats[filepath.Ext(file)]))
		})
	}
}

// The path of an error is its own: later errors, and the walk that goes on, do not change it.
func TestDuplicateNames_YAMLPathsAreIndependent(t *testing.T) {
	t.Parallel()

	body := `flag:
  a:
    - b:
        c:
          - d: 1
            d: 2
          - e: 1
            e: 2
        f: 1
        f: 2
    - g: 1
      g: 2
  h:
    - 1
  h:
    - 2
`

	errs := flagfile.DuplicateNames([]byte(body), formatYAML)
	require.Len(t, errs, 5)

	paths := make([][]string, 0, len(errs))

	for _, flagErr := range errs {
		var dup *flagfile.DuplicateNameError

		require.ErrorAs(t, flagErr.Err, &dup)

		paths = append(paths, dup.Path)
	}

	assert.Equal(t, [][]string{
		{flagKey, "a", "0", "b", "c", "0", "d"},
		{flagKey, "a", "0", "b", "c", "1", "e"},
		{flagKey, "a", "0", "b", "f"},
		{flagKey, "a", "1", "g"},
		{flagKey, "h"},
	}, paths)
}

func TestParseProblem_PreservesYAMLPanic(t *testing.T) {
	t.Parallel()

	dup := []flagfile.FlagError{{Flag: "f", Err: &flagfile.DuplicateNameError{Path: []string{"f"}, Line: 2}}}

	tests := []struct {
		parseErr   error
		wantErr    error
		name       string
		format     string
		duplicates []flagfile.FlagError
	}{
		{
			name:       "yaml panic is preserved even when duplicates are present",
			parseErr:   yamlsafe.ErrPanic,
			format:     formatYAML,
			duplicates: dup,
			wantErr:    yamlsafe.ErrPanic,
		},
		{
			name:       "nil parse error returns nil",
			format:     formatYAML,
			duplicates: dup,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := flagfile.ParseProblem(tt.parseErr, tt.format, tt.duplicates)
			if tt.wantErr == nil {
				require.NoError(t, err)

				return
			}

			require.ErrorIs(t, err, tt.wantErr)
		})
	}
}
