package configfile_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmdhelpers/configfile"
)

const (
	formatJSON = "json"
	formatYAML = "yaml"
	formatTOML = "toml"
)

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
		{name: "yaml empty", format: formatYAML, body: ""},
		{name: "yaml syntax error", format: formatYAML, body: "a: ["},
		{
			name: "yaml key in a list of flags is a scalar entry", format: formatYAML,
			body: "f:\n  ? [a, b]\n  : 1\n  ? [a, b]\n  : 2\n",
		},
		{name: "yaml legacy format name", format: "YML", body: "f: {a: 1}\nf: {a: 2}\n", want: []wantDuplicate{
			{"f", "duplicate flag name, the flag is written twice (repeated at line 2)"},
		}},
		// TOML: the decoder refuses the repeat, the parser of the library gives the path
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
			name: "toml array of tables is a list, not a duplicate", format: formatTOML,
			body: "[f]\n[[f.targeting]]\nname=\"a\"\n[[f.targeting]]\nname=\"b\"\n",
		},
		{name: "toml syntax error", format: formatTOML, body: "a = "},
		{name: "toml empty", format: formatTOML, body: ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			errs := configfile.DuplicateNames([]byte(tt.body), tt.format)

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

	errs := configfile.DuplicateNames([]byte(body), formatJSON)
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

	errs := configfile.DuplicateNames([]byte(body), formatJSON)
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
		err  configfile.DuplicateNameError
	}{
		{"no position", "duplicate name in field f.a", configfile.DuplicateNameError{Path: []string{"f", "a"}}},
		{"no path", "duplicate flag name, the flag is written twice", configfile.DuplicateNameError{}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, tt.err.Error())
		})
	}
}

func TestValidateFile(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		format string
		body   string
		want   []wantDuplicate
	}{
		{
			name: "valid file", format: formatJSON,
			body: `{"f":{"variations":{"a":1,"b":2},"defaultRule":{"variation":"a"}}}`,
		},
		{
			name:   "invalid flags and duplicates are sorted by flag",
			format: formatJSON,
			body:   `{"b":{"variations":{"a":1,"b":2}},"a":{"variations":{"a":1,"b":2}},"a":{"variations":{"a":1,"b":2}}}`,
			want: []wantDuplicate{
				{"a", "validating the flag: missing default rule"},
				{"a", "duplicate flag name, the flag is written twice (repeated at byte offset 67)"},
				{"b", "validating the flag: missing default rule"},
			},
		},
		{
			name: "yaml that does not decode is reported by its duplicates", format: formatYAML,
			body: "f:\n  x: 1\n  x: 2\n",
			want: []wantDuplicate{{"f", "duplicate name in field f.x (repeated at line 3)"}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			flags, _ := configfile.ParseConfig([]byte(tt.body), tt.format)

			var got []wantDuplicate
			for _, flagErr := range configfile.ValidateFile(flags, []byte(tt.body), tt.format) {
				got = append(got, wantDuplicate{flagErr.Flag, flagErr.Err.Error()})
			}

			assert.Equal(t, tt.want, got)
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

			assert.Empty(t, configfile.DuplicateNames(data, formats[filepath.Ext(file)]))
		})
	}
}
