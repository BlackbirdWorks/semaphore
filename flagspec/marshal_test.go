package flagspec_test

import (
	"embed"
	"encoding/json/jsontext"
	"math"
	"reflect"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/testhelpers/fixture"
)

//go:embed testdata/fixtures
var fixturesFS embed.FS

func TestMarshal_Fixtures(t *testing.T) {
	t.Parallel()

	tests := []struct { //nolint:govet // fieldalignment: the columns of the table are in reading order
		name    string
		fixture string
		marshal func() ([]byte, error)
	}{
		{
			"manifest yaml",
			fileManifestYAML,
			func() ([]byte, error) { return flagspec.Marshal(fixtureDocument()) },
		},
		{
			"flagset yaml",
			fileFlagSetYAML,
			func() ([]byte, error) { return flagspec.MarshalFlagSet(fixtureFlagSet()) },
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := tt.marshal()
			require.NoError(t, err)
			fixture.Assert(t, fixturesFS, tt.fixture, got)

			again, err := tt.marshal()
			require.NoError(t, err)
			assert.Equal(t, string(got), string(again), "output is byte-identical on every run")
		})
	}
}

func TestRoundTrip(t *testing.T) {
	t.Parallel()

	wantDocument := fixtureDocument()
	wantDocument.APIVersion, wantDocument.Kind = flagspec.APIVersion, flagspec.DocumentKindManifest
	wantSet := fixtureFlagSet()
	wantSet.APIVersion, wantSet.Kind = flagspec.APIVersion, flagspec.DocumentKindFlagSet

	t.Run("manifest yaml", func(t *testing.T) {
		t.Parallel()
		roundTripDocument(t, flagspec.Marshal, wantDocument)
	})
	t.Run("flagset yaml", func(t *testing.T) {
		t.Parallel()
		roundTripFlagSet(t, flagspec.MarshalFlagSet, wantSet)
	})
}

// TestFixturesAreRead: the fixture files, YAML and JSON, are read back as the documents they stand for.
func TestFixturesAreRead(t *testing.T) {
	t.Parallel()

	wantDocument := fixtureDocument()
	wantDocument.APIVersion, wantDocument.Kind = flagspec.APIVersion, flagspec.DocumentKindManifest
	wantSet := fixtureFlagSet()
	wantSet.APIVersion, wantSet.Kind = flagspec.APIVersion, flagspec.DocumentKindFlagSet
	wantSegments := wantSegmentsV1()

	for _, file := range []string{fileManifestYAML, "manifest.json"} {
		t.Run(file, func(t *testing.T) {
			t.Parallel()

			got, info, err := flagspec.Unmarshal(fixture.Read(t, fixturesFS, file))
			require.NoError(t, err)
			assert.Empty(t, info.UnknownFields)
			assert.Equal(t, wantDocument, got)
		})
	}

	for _, file := range []string{fileFlagSetYAML, "flagset.json"} {
		t.Run(file, func(t *testing.T) {
			t.Parallel()

			got, info, err := flagspec.UnmarshalFlagSet(fixture.Read(t, fixturesFS, file))
			require.NoError(t, err)
			assert.Empty(t, info.UnknownFields)
			assert.Equal(t, wantSet, got)
		})
	}

	for _, file := range []string{"segments.yaml", "segments.json"} {
		t.Run(file, func(t *testing.T) {
			t.Parallel()

			got, info, err := flagspec.UnmarshalSegments(fixture.Read(t, fixturesFS, file))
			require.NoError(t, err)
			assert.Empty(t, info.UnknownFields)
			assert.Equal(t, wantSegments, got)
		})
	}

	for file, format := range map[string]string{
		"flagfile.yaml": flagspec.FormatYAML, "flagfile.json": flagspec.FormatJSON,
	} {
		t.Run(file, func(t *testing.T) {
			t.Parallel()

			got, info, err := flagspec.UnmarshalFlags(fixture.Read(t, fixturesFS, file), format)
			require.NoError(t, err)
			assert.Empty(t, info.UnknownFields)
			assert.Equal(t, fixtureFlags(), got)
		})
	}
}

func roundTripDocument(
	t *testing.T,
	marshal func(*flagspec.Document) ([]byte, error),
	want *flagspec.Document,
) {
	t.Helper()

	b, err := marshal(fixtureDocument())
	require.NoError(t, err)

	got, info, err := flagspec.Unmarshal(b)
	require.NoError(t, err)
	assert.Empty(t, info.UnknownFields)
	assert.Equal(t, want, got)
}

func roundTripFlagSet(
	t *testing.T,
	marshal func(*flagspec.FlagSetFile) ([]byte, error),
	want *flagspec.FlagSetFile,
) {
	t.Helper()

	b, err := marshal(fixtureFlagSet())
	require.NoError(t, err)

	got, info, err := flagspec.UnmarshalFlagSet(b)
	require.NoError(t, err)
	assert.Empty(t, info.UnknownFields)
	assert.Equal(t, want, got)
}

func TestMarshalNilAndHeader(t *testing.T) {
	t.Parallel()

	_, errDocument := flagspec.Marshal(nil)
	_, errSet := flagspec.MarshalFlagSet(nil)
	_, errVersion := flagspec.Marshal(&flagspec.Document{APIVersion: "semaphore/v9"})
	_, errKind := flagspec.MarshalFlagSet(&flagspec.FlagSetFile{Kind: "Manifest"})

	tests := []struct { //nolint:govet // fieldalignment: the columns of the table are in reading order
		name    string
		err     error
		wantErr error
	}{
		{"nil document", errDocument, flagspec.ErrNilDocument},
		{"nil flag set", errSet, flagspec.ErrNilDocument},
		{"foreign apiVersion", errVersion, flagspec.ErrUnsupportedAPIVersion},
		{"foreign kind", errKind, flagspec.ErrWrongKind},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			require.ErrorIs(t, tt.err, tt.wantErr)
		})
	}
}

// yaml11Type returns the type a YAML 1.1 reader gives to the plain scalar text.
func yaml11Type(text string) string {
	patterns := map[string]*regexp.Regexp{
		"bool": regexp.MustCompile(
			`^(y|Y|yes|Yes|YES|n|N|no|No|NO|true|True|TRUE|false|False|FALSE|on|On|ON|off|Off|OFF)$`,
		),
		textNull: regexp.MustCompile(`^(~|null|Null|NULL|)$`),
		keyInt: regexp.MustCompile(
			`^[-+]?(0b[0-1_]+|0[0-7_]+|0x[0-9a-fA-F_]+|[0-9][0-9_]*|[1-9][0-9_]*(:[0-5]?[0-9])+)$`,
		),
		"decimal": regexp.MustCompile(
			`^([-+]?([0-9][0-9_]*)?\.[0-9.]*([eE][-+][0-9]+)?|[-+]?[0-9][0-9_]*(:[0-5]?[0-9])+\.[0-9_]*|` +
				`[-+]?\.(inf|Inf|INF)|\.(nan|NaN|NAN))$`,
		),
		"float-exp": regexp.MustCompile(`^[-+]?\d[0-9_]*([eE][-+]?\d+)$`),
		"timestamp": regexp.MustCompile(`^\d{4}-\d{2}-\d{2}([Tt ].*)?$`),
		"merge":     regexp.MustCompile(`^(<<|=)$`),
	}

	for typ, re := range patterns {
		if re.MatchString(text) {
			return typ
		}
	}

	return "str"
}

// stringScalars walks a parsed document and returns every scalar node.
func scalars(node *yaml.Node) []*yaml.Node {
	var out []*yaml.Node
	if node.Kind == yaml.ScalarNode {
		out = append(out, node)
	}

	for _, child := range node.Content {
		out = append(out, scalars(child)...)
	}

	return out
}

func TestScalarQuoting(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		value string
	}{
		{textYes, textYes},
		{"Yes", "Yes"},
		{"YES", "YES"},
		{"no", "no"},
		{"No", "No"},
		{"on", "on"},
		{"On", "On"},
		{variationOff, variationOff},
		{"Off", "Off"},
		{"y", "y"},
		{"Y", "Y"},
		{"n", "n"},
		{"N", "N"},
		{"true", textTrue},
		{"False", "False"},
		{"leading zeros", "007"},
		{"exponent", textExp},
		{"integer", "42"},
		{keyFloat, "1.5"},
		{"hex", "0x1F"},
		{"octal", "0o17"},
		{"sexagesimal", "1:30"},
		{"underscore", "1_000"},
		{"date", textDate},
		{"datetime", "2026-01-01T10:00:00Z"},
		{textNull, textNull},
		{"Null", "Null"},
		{"tilde", "~"},
		{"empty string", ""},
		{"nan", ".nan"},
		{"inf", "-.inf"},
		{"signed", "+5"},
		{"merge", "<<"},
		{"plain", "hello world"},
		{"colon", "a: b"},
		{"hash", "a #b"},
		{"multi line", "a\nb"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			set := &flagspec.FlagSetFile{FlagSets: []flagspec.FlagSet{{
				Name:           tt.value,
				Sources:        []string{tt.value, tt.value + "x"},
				SegmentSources: []string{tt.value},
				APIKeys:        []string{tt.value + "x"},
			}}}

			b, err := flagspec.MarshalFlagSet(set)
			require.NoError(t, err)

			// Reading the output back gives the document as it was.
			got, info, err := flagspec.UnmarshalFlagSet(b)
			require.NoError(t, err)
			assert.Empty(t, info.UnknownFields)
			assert.Equal(t, set.FlagSets, got.FlagSets, "%s", b)

			// YAML 1.2 reading (yaml.v3): decoded into any, every value is the original string.
			var decoded struct {
				FlagSets []struct {
					Name    string   `yaml:"name"`
					Sources []string `yaml:"sources"`
				} `yaml:"flagSets"`
			}

			require.NoError(t, yaml.Unmarshal(b, &decoded))
			require.Len(t, decoded.FlagSets, 1)
			assert.Equal(t, tt.value, decoded.FlagSets[0].Name)
			assert.Equal(t, []string{tt.value, tt.value + "x"}, decoded.FlagSets[0].Sources)

			// Both readings agree on every scalar that holds the string: the node is either quoted (a
			// string in both) or a plain scalar that is a string under 1.2 and under 1.1.
			var doc yaml.Node

			require.NoError(t, yaml.Unmarshal(b, &doc))

			quotedStyles := yaml.DoubleQuotedStyle | yaml.SingleQuotedStyle | yaml.LiteralStyle | yaml.FoldedStyle

			// The name, two sources, a segment source and an API key hold the string or the string plus "x".
			const wantScalars = 5

			matched := 0

			for _, scalar := range scalars(&doc) {
				if scalar.Value != tt.value && scalar.Value != tt.value+"x" {
					continue
				}

				matched++

				assert.Equal(t, "!!str", scalar.Tag, "1.2 reading of %q in\n%s", scalar.Value, b)

				if scalar.Style&quotedStyles == 0 {
					assert.Equal(t, "str", yaml11Type(scalar.Value), "1.1 reading of plain %q in\n%s", scalar.Value, b)
				}
			}

			assert.Equal(t, wantScalars, matched, "every scalar that holds the string was checked")
			assert.NotContains(t, string(b), "&", "no anchors")
		})
	}
}

// stringCorpus is a list of strings that a naive writer corrupts: control characters, edge whitespace, YAML
// syntax, unicode separators, long lines.
func stringCorpus() []string {
	return []string{
		"\n",
		"\n\nx",
		"x\n",
		"\ta\n\tb",
		"\t",
		" lead",
		"trail ",
		"  both  ",
		"\r\n",
		"a\rb",
		"a\u2028b",
		"a\u2029b",
		"\x00",
		"a\x00b",
		"\x1b[0m",
		"\u0085",
		"\ufeffbom",
		"a\u00a0b",
		"\u00a0",
		"emoji \U0001F600",
		"caf\u00e9",
		`"quoted"`,
		`'single'`,
		"a: b",
		"- x",
		"# comment",
		"a #b",
		"&anchor",
		"*alias",
		"!tag",
		"|",
		">",
		"%x",
		"@x",
		"`x`",
		"{}",
		"[]",
		"{a: b}",
		"[a, b]",
		"? x",
		": x",
		"key: value\nother: 2",
		`back\slash`,
		`trailing\`,
		"a  b",
		"a   b  c",
		strings.Repeat("word ", 80),
		strings.Repeat("x", 400),
		strings.Repeat("a  b ", 60),
		"line1\nline2\n",
		"\n\n\n",
		"- a\n- b",
		"---",
		"...",
		"--- x",
		textYes,
		"no",
		"on",
		variationOff,
		"y",
		"n",
		"007",
		textExp,
		textDate,
		"2026-01-01T00:00:00Z",
		textNull,
		"~",
		"<<",
		"=",
		".inf",
		"-.5",
		"+1",
		"0x1f",
		"0o17",
		"1_000",
		"1:30",
		textTrue,
		"",
	}
}

func TestStringsRoundTripEveryPosition(t *testing.T) {
	t.Parallel()

	for _, text := range stringCorpus() {
		t.Run(strings.ToValidUTF8(text, "?")[:min(len(text), 12)], func(t *testing.T) {
			t.Parallel()

			set := &flagspec.FlagSetFile{
				FlagSets: []flagspec.FlagSet{{Name: text, Sources: []string{text}, APIKeys: []string{text}}},
			}
			document := &flagspec.Document{
				Channel:    text,
				Generation: 1,
				Objects: []flagspec.Object{
					{Name: text, Kind: text, Connection: text, Key: text, Format: text, VersionID: text},
				},
			}

			data, err := flagspec.MarshalFlagSet(set)
			require.NoError(t, err)

			gotSet, _, err := flagspec.UnmarshalFlagSet(data)
			require.NoError(t, err, "%s", data)
			assert.Equal(
				t,
				flagspec.FlagSet{Name: text, Sources: []string{text}, APIKeys: []string{text}},
				gotSet.FlagSets[0],
			)

			data, err = flagspec.Marshal(document)
			require.NoError(t, err)

			gotDocument, _, err := flagspec.Unmarshal(data)
			require.NoError(t, err, "%s", data)
			assert.Equal(t, document.Objects, gotDocument.Objects)
			assert.Equal(t, text, gotDocument.Channel)
		})
	}
}

func TestMarshalRejectsUnwritableValues(t *testing.T) {
	t.Parallel()

	tests := []struct {
		marshal func() ([]byte, error)
		name    string
	}{
		{
			func() ([]byte, error) {
				return flagspec.MarshalFlagSet(&flagspec.FlagSetFile{
					FlagSets: []flagspec.FlagSet{{Name: "bad \xff utf8"}},
				})
			},
			"invalid UTF-8 in a flag set",
		},
		{
			func() ([]byte, error) {
				return flagspec.Marshal(&flagspec.Document{Channel: "bad \xff"})
			},
			"invalid UTF-8 in a document",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, err := tt.marshal()

			require.ErrorIs(t, err, flagspec.ErrUnsupportedValue)
			assert.Contains(t, err.Error(), "unsupported value")
		})
	}
}

const hugeUnsigned uint64 = 12345678901234567890

// TestNumberTypesAreReadAsWritten: an integer stays an integer and a float stays a float, in both formats, up
// to the largest unsigned integer.
func TestNumberTypesAreReadAsWritten(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		data   string
		format string
	}{
		{
			"as yaml",
			"n:\n  variations:\n    float: 2.0\n    int: 2\n    negative: -5\n    big: 9007199254740993\n" +
				"    huge: 12345678901234567890\n    exp: 1.5e+30\n    fraction: 0.1\n    zero: 0.0\n" +
				"  defaultRule:\n    variation: float\n",
			flagspec.FormatYAML,
		},
		{
			"as json",
			`{"n":{"variations":{"float":2.0,"int":2,"negative":-5,"big":9007199254740993,` +
				`"huge":12345678901234567890,"exp":1.5e+30,"fraction":0.1,"zero":0.0},` +
				`"defaultRule":{"variation":"float"}}}`,
			flagspec.FormatJSON,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, info, err := flagspec.UnmarshalFlags([]byte(tt.data), tt.format)
			require.NoError(t, err)
			assert.Empty(t, info.UnknownFields)

			variations := got["n"].Variations
			assert.IsType(t, float64(0), variations[keyFloat])
			assert.InDelta(t, 2.0, variations[keyFloat], 0)
			assert.Equal(t, 2, variations[keyInt])
			assert.Equal(t, 9007199254740993, variations["big"])
			assert.Equal(t, hugeUnsigned, variations[keyHuge])
			assert.IsType(t, float64(0), variations["exp"])
			assert.InEpsilon(t, 1.5e30, variations["exp"], 0)
			assert.Equal(t, map[string]any{
				keyFloat: 2.0, keyInt: 2, "negative": -5, "big": 9007199254740993, keyHuge: hugeUnsigned,
				"exp": 1.5e30, "fraction": 0.1, "zero": 0.0,
			}, variations)
		})
	}
}

func TestNumberOutOfRangeLiterals(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		data   string
		format string
	}{
		{
			"yaml integer above uint64",
			"f:\n  metadata:\n    k: 123456789012345678901234567890\n",
			flagspec.FormatYAML,
		},
		{
			"json integer above uint64",
			`{"f":{"metadata":{"k":123456789012345678901234567890}}}`,
			flagspec.FormatJSON,
		},
		{"json float overflow", `{"f":{"metadata":{"k":1e999}}}`, flagspec.FormatJSON},
		{"yaml nan", "f:\n  metadata:\n    k: .nan\n", flagspec.FormatYAML},
		{"yaml infinity", "f:\n  metadata:\n    k: -.inf\n", flagspec.FormatYAML},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, _, err := flagspec.UnmarshalFlags([]byte(tt.data), tt.format)
			require.ErrorIs(t, err, flagspec.ErrDecode)
		})
	}
}

func TestVariationTypesMirrorTheEngine(t *testing.T) {
	t.Parallel()

	tests := []struct {
		variations map[string]any
		name       string
		wantValid  bool
	}{
		{map[string]any{"a": 1, "b": 2.5}, "int and float", true},
		{map[string]any{"a": int8(1), "b": uint16(2), "c": int64(3), "d": float32(1.5)}, "sized ints", true},
		{map[string]any{"a": uint64(5), "b": 1}, "uint64 within int64", true},
		{map[string]any{"a": uint64(math.MaxInt64) + 1, "b": 1}, "uint64 above int64", false},
		{map[string]any{"a": hugeUnsigned}, "only uint64 above int64", false},
		{map[string]any{"a": jsontext.Value("1"), "b": 2}, "a number literal", true},
		{
			map[string]any{"a": jsontext.Value("1.50e3"), "b": 2.5},
			"a number literal with a fraction and exponent",
			true,
		},
		{map[string]any{"a": jsontext.Value("12345678901234567890"), "b": 1}, "a literal above int64", false},
		{map[string]any{"a": jsontext.Value("1e999"), "b": 1}, "a literal out of range", false},
		{map[string]any{"a": jsontext.Value(`"x"`), "b": 1}, "a literal that is a string", false},
		{map[string]any{"a": jsontext.Value("01"), "b": 1}, "a literal with a leading zero", false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := flagspec.ValidateFlags(flagspec.Flags{"f": {
				Variations: tt.variations, DefaultRule: &flagspec.Rule{Percentage: map[string]float64{"a": 1}},
			}})

			if tt.wantValid {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, flagspec.ErrInvalid)
			}
		})
	}
}

func TestMergeKeysCannotLoopOrHideTheHeader(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		data    string
		wantErr bool
	}{
		{"self merge", "apiVersion: semaphore/v1\nkind: Manifest\n<<: &a\n  <<: *a\n", true},
		{"merge of a list that contains itself", "apiVersion: semaphore/v1\nkind: Manifest\n<<: &a\n  - *a\n", true},
		{
			"header from a merge",
			"<<: &h {apiVersion: semaphore/v1, kind: Manifest}\nchannel: c\ngeneration: 1\nobjects: []\n",
			false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, _, err := flagspec.Unmarshal([]byte(tt.data))
			if tt.wantErr {
				require.ErrorIs(t, err, flagspec.ErrDecode)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, "c", got.Channel)
		})
	}
}

func TestAnAliasedStringIsNotTurnedIntoATimestamp(t *testing.T) {
	t.Parallel()

	stamp := "2026-01-02T03:04:05Z"

	t.Run("the alias keeps its string in free-form positions", func(t *testing.T) {
		t.Parallel()

		data := "f:\n  metadata:\n    a: &d \"" + stamp + "\"\n    b: *d\n"
		got, _, err := flagspec.UnmarshalFlags([]byte(data), flagspec.FormatYAML)
		require.NoError(t, err)
		assert.Equal(t, map[string]any{"a": stamp, "b": stamp}, got["f"].Metadata)
	})

	t.Run("an anchored string is not a timestamp field", func(t *testing.T) {
		t.Parallel()

		data := "apiVersion: semaphore/v1\nkind: Manifest\ncreatedAt: &d \"" + stamp + "\"\n"
		_, _, err := flagspec.Unmarshal([]byte(data))
		require.ErrorIs(t, err, flagspec.ErrDecode)
	})

	t.Run("a quoted string without an anchor is", func(t *testing.T) {
		t.Parallel()

		data := "apiVersion: semaphore/v1\nkind: Manifest\ncreatedAt: \"" + stamp + "\"\n"
		got, _, err := flagspec.Unmarshal([]byte(data))
		require.NoError(t, err)
		assert.Equal(t, fixtureTime(2).UTC(), got.CreatedAt.UTC())
	})
}

// yamlNameViolations lists the exported fields of the type, and of every type it holds, that have no yaml name.
func yamlNameViolations(typ reflect.Type, seen map[reflect.Type]bool) []string {
	for typ.Kind() == reflect.Pointer || typ.Kind() == reflect.Slice {
		typ = typ.Elem()
	}

	if typ.Kind() != reflect.Struct || typ == reflect.TypeFor[time.Time]() || seen[typ] {
		return nil
	}

	seen[typ] = true

	var bad []string

	for field := range typ.Fields() {
		if !field.IsExported() {
			continue
		}

		name, _, _ := strings.Cut(field.Tag.Get("yaml"), ",")
		if name == "" {
			bad = append(bad, typ.String()+"."+field.Name)
		}

		bad = append(bad, yamlNameViolations(field.Type, seen)...)
	}

	return bad
}

// TestMarshalledFieldsHaveAYamlName walks every field of the documents that Marshal writes: each exported field names
// itself in YAML (or is left out with "-"), because the writer refuses a field with no name.
func TestMarshalledFieldsHaveAYamlName(t *testing.T) {
	t.Parallel()

	tests := []struct {
		value any
		name  string
	}{
		{name: "Document", value: flagspec.Document{}},
		{name: "FlagSetFile", value: flagspec.FlagSetFile{}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Empty(t, yamlNameViolations(reflect.TypeOf(tt.value), map[reflect.Type]bool{}))
		})
	}
}
