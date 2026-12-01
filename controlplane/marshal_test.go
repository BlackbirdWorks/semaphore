package controlplane_test

import (
	"embed"
	"encoding/json"
	"fmt"
	"math"
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/controlplane"
	"github.com/blackbirdworks/semaphore/modules/core/dto"
	"github.com/blackbirdworks/semaphore/modules/core/evaluation"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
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
			"manifest.yaml",
			func() ([]byte, error) { return controlplane.MarshalManifest(fixtureManifest()) },
		},
		{
			"manifest json",
			"manifest.json",
			func() ([]byte, error) { return controlplane.MarshalManifestJSON(fixtureManifest()) },
		},
		{
			"flagset yaml",
			"flagset.yaml",
			func() ([]byte, error) { return controlplane.MarshalFlagSet(fixtureFlagSet()) },
		},
		{
			"flagset json",
			"flagset.json",
			func() ([]byte, error) { return controlplane.MarshalFlagSetJSON(fixtureFlagSet()) },
		},
		{
			"segments yaml",
			"segments.yaml",
			func() ([]byte, error) { return controlplane.MarshalSegments(wantSegmentsV1()) },
		},
		{
			"segments json",
			"segments.json",
			func() ([]byte, error) { return controlplane.MarshalSegmentsJSON(wantSegmentsV1()) },
		},
		{"flags yaml", "flagfile.yaml", func() ([]byte, error) { return controlplane.MarshalFlags(fixtureFlags()) }},
		{
			"flags json",
			"flagfile.json",
			func() ([]byte, error) { return controlplane.MarshalFlagsJSON(fixtureFlags()) },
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

	wantManifest := fixtureManifest()
	wantManifest.APIVersion, wantManifest.Kind = controlplane.APIVersion, controlplane.DocumentKindManifest
	wantSet := fixtureFlagSet()
	wantSet.APIVersion, wantSet.Kind = controlplane.APIVersion, controlplane.DocumentKindFlagSet

	t.Run("manifest yaml", func(t *testing.T) {
		t.Parallel()
		roundTripManifest(t, controlplane.MarshalManifest, wantManifest)
	})
	t.Run("manifest json", func(t *testing.T) {
		t.Parallel()
		roundTripManifest(t, controlplane.MarshalManifestJSON, wantManifest)
	})
	t.Run("flagset yaml", func(t *testing.T) {
		t.Parallel()
		roundTripFlagSet(t, controlplane.MarshalFlagSet, wantSet)
	})
	t.Run("flagset json", func(t *testing.T) {
		t.Parallel()
		roundTripFlagSet(t, controlplane.MarshalFlagSetJSON, wantSet)
	})
	t.Run("flags yaml", func(t *testing.T) {
		t.Parallel()
		roundTripFlags(t, controlplane.MarshalFlags, controlplane.FormatYAML)
	})
	t.Run("flags json", func(t *testing.T) {
		t.Parallel()
		roundTripFlags(t, controlplane.MarshalFlagsJSON, controlplane.FormatJSON)
	})
}

func roundTripManifest(
	t *testing.T,
	marshal func(*controlplane.Manifest) ([]byte, error),
	want *controlplane.Manifest,
) {
	t.Helper()

	b, err := marshal(fixtureManifest())
	require.NoError(t, err)

	got, info, err := controlplane.UnmarshalManifest(b)
	require.NoError(t, err)
	assert.Empty(t, info.UnknownFields)
	assert.Equal(t, want, got)
}

func roundTripFlagSet(
	t *testing.T,
	marshal func(*controlplane.FlagSetDocument) ([]byte, error),
	want *controlplane.FlagSetDocument,
) {
	t.Helper()

	b, err := marshal(fixtureFlagSet())
	require.NoError(t, err)

	got, info, err := controlplane.UnmarshalFlagSet(b)
	require.NoError(t, err)
	assert.Empty(t, info.UnknownFields)
	assert.Equal(t, want, got)
}

func roundTripFlags(t *testing.T, marshal func(controlplane.Flags) ([]byte, error), format string) {
	t.Helper()

	b, err := marshal(fixtureFlags())
	require.NoError(t, err)

	got, info, err := controlplane.UnmarshalFlags(b, format)
	require.NoError(t, err)
	assert.Empty(t, info.UnknownFields)
	assert.Equal(t, fixtureFlags(), got)
}

func TestMarshalNilAndHeader(t *testing.T) {
	t.Parallel()

	_, errManifest := controlplane.MarshalManifest(nil)
	_, errManifestJSON := controlplane.MarshalManifestJSON(nil)
	_, errSet := controlplane.MarshalFlagSet(nil)
	_, errSetJSON := controlplane.MarshalFlagSetJSON(nil)
	_, errFlags := controlplane.MarshalFlags(nil)
	_, errFlagsJSON := controlplane.MarshalFlagsJSON(nil)
	_, errVersion := controlplane.MarshalManifest(&controlplane.Manifest{APIVersion: "semaphore/v9"})
	_, errKind := controlplane.MarshalFlagSet(&controlplane.FlagSetDocument{Kind: "Manifest"})

	tests := []struct { //nolint:govet // fieldalignment: the columns of the table are in reading order
		name    string
		err     error
		wantErr error
	}{
		{"nil manifest", errManifest, controlplane.ErrNilDocument},
		{"nil manifest json", errManifestJSON, controlplane.ErrNilDocument},
		{"nil flag set", errSet, controlplane.ErrNilDocument},
		{"nil flag set json", errSetJSON, controlplane.ErrNilDocument},
		{"nil flags", errFlags, controlplane.ErrNilDocument},
		{"nil flags json", errFlagsJSON, controlplane.ErrNilDocument},
		{"foreign apiVersion", errVersion, controlplane.ErrUnsupportedAPIVersion},
		{"foreign kind", errKind, controlplane.ErrWrongKind},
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

			flags := controlplane.Flags{tt.value + "x": {
				Variations:  map[string]any{tt.value: tt.value, "v": tt.value},
				DefaultRule: &controlplane.Rule{Variation: new("v")},
			}, tt.value: {Variations: map[string]any{"v": tt.value}}}

			b, err := controlplane.MarshalFlags(flags)
			require.NoError(t, err)

			// Reading the output back gives every flag as it was: names, variation names and values.
			got, info, err := controlplane.UnmarshalFlags(b, controlplane.FormatYAML)
			require.NoError(t, err)
			assert.Empty(t, info.UnknownFields)
			assert.Equal(t, flags, got, "%s", b)

			// YAML 1.2 reading (yaml.v3): decoded into any, every value and key is the original string.
			var decoded map[string]map[string]any

			require.NoError(t, yaml.Unmarshal(b, &decoded))

			variations, ok := decoded[tt.value]["variations"].(map[string]any)
			require.True(t, ok)
			assert.Equal(t, tt.value, variations["v"])
			assert.Len(t, decoded, 2, "both flags are written")

			// Both readings agree on every scalar that holds the string: the node is either quoted (a
			// string in both) or a plain scalar that is a string under 1.2 and under 1.1.
			var doc yaml.Node

			require.NoError(t, yaml.Unmarshal(b, &doc))

			quotedStyles := yaml.DoubleQuotedStyle | yaml.SingleQuotedStyle | yaml.LiteralStyle | yaml.FoldedStyle

			// Two flag names, one variation key and three variation values hold the string or the string plus "x".
			const wantScalars = 6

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

// stringsFlags puts a string in every position of a flag file that holds text.
func stringsFlags(text string) controlplane.Flags {
	return controlplane.Flags{
		text: {
			Version:      new(text),
			Variations:   map[string]any{text: text, "other": text},
			Targeting:    []controlplane.Rule{{Name: new(text), Query: new(text), Variation: new(text)}},
			BucketingKey: new(text),
			DefaultRule:  &controlplane.Rule{Variation: new(text)},
			Metadata:     map[string]any{text: text, keyList: []any{text, map[string]any{text: text}}},
		},
	}
}

func TestStringsRoundTripEveryPosition(t *testing.T) {
	t.Parallel()

	for _, text := range stringCorpus() {
		t.Run(strings.ToValidUTF8(text, "?")[:min(len(text), 12)], func(t *testing.T) {
			t.Parallel()

			flags := stringsFlags(text)
			set := &controlplane.FlagSetDocument{
				FlagSets: []controlplane.FlagSet{{Name: text, Sources: []string{text}, APIKeys: []string{text}}},
			}
			manifest := &controlplane.Manifest{
				Channel:    text,
				Generation: 1,
				Objects: []controlplane.ManifestObject{
					{Name: text, Kind: text, Connection: text, Key: text, Format: text, VersionID: text},
				},
			}

			for _, asJSON := range []bool{false, true} {
				writeFlags, writeSet := controlplane.MarshalFlags, controlplane.MarshalFlagSet
				writeManifest := controlplane.MarshalManifest
				format := controlplane.FormatYAML

				if asJSON {
					writeFlags, writeSet = controlplane.MarshalFlagsJSON, controlplane.MarshalFlagSetJSON
					writeManifest = controlplane.MarshalManifestJSON
					format = controlplane.FormatJSON
				}

				data, err := writeFlags(flags)
				require.NoError(t, err)

				gotFlags, info, err := controlplane.UnmarshalFlags(data, format)
				require.NoError(t, err, "%s", data)
				assert.Empty(t, info.UnknownFields)
				assert.Equal(t, flags, gotFlags, "%s", data)

				data, err = writeSet(set)
				require.NoError(t, err)

				gotSet, _, err := controlplane.UnmarshalFlagSet(data)
				require.NoError(t, err, "%s", data)
				assert.Equal(
					t,
					controlplane.FlagSet{Name: text, Sources: []string{text}, APIKeys: []string{text}},
					gotSet.FlagSets[0],
				)

				data, err = writeManifest(manifest)
				require.NoError(t, err)

				gotManifest, _, err := controlplane.UnmarshalManifest(data)
				require.NoError(t, err, "%s", data)
				assert.Equal(t, manifest.Objects, gotManifest.Objects)
				assert.Equal(t, text, gotManifest.Channel)
			}
		})
	}
}

func TestMarshalRejectsUnwritableValues(t *testing.T) {
	t.Parallel()

	withMeta := func(value any) controlplane.Flags {
		return controlplane.Flags{"f": {Metadata: map[string]any{"k": value}}}
	}

	tests := []struct {
		flags controlplane.Flags
		name  string
	}{
		{withMeta(math.NaN()), "NaN"},
		{withMeta(math.Inf(1)), "positive infinity"},
		{withMeta(math.Inf(-1)), "negative infinity"},
		{withMeta(map[int]string{1: "x"}), "map with integer keys"},
		{withMeta(map[any]any{"a": 1}), "map of any keys"},
		{withMeta("bad \xff utf8"), "invalid UTF-8 string"},
		{withMeta(make(chan int)), "channel"},
		{controlplane.Flags{"bad \xff key": {}}, "invalid UTF-8 key"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, yamlErr := controlplane.MarshalFlags(tt.flags)
			_, jsonErr := controlplane.MarshalFlagsJSON(tt.flags)

			require.ErrorIs(t, yamlErr, controlplane.ErrUnsupportedValue)
			require.ErrorIs(t, jsonErr, controlplane.ErrUnsupportedValue)
			assert.Contains(t, yamlErr.Error(), "unsupported value")
		})
	}
}

const hugeUnsigned uint64 = 12345678901234567890

func numbersFlags() controlplane.Flags {
	return controlplane.Flags{"n": {
		Variations: map[string]any{
			keyFloat:   2.0,
			keyInt:     2,
			"negative": -5,
			"big":      9007199254740993,
			keyHuge:    hugeUnsigned,
			"exp":      1.5e30,
			"fraction": 0.1,
			"zero":     0.0,
		},
		DefaultRule: &controlplane.Rule{Variation: new(keyFloat)},
	}}
}

func TestNumberTypesSurviveBothFormats(t *testing.T) {
	t.Parallel()

	tests := []struct {
		marshal    func(controlplane.Flags) ([]byte, error)
		name       string
		format     string
		wantSpells []string
	}{
		{
			controlplane.MarshalFlags,
			"as yaml",
			controlplane.FormatYAML,
			[]string{
				"float: 2.0\n",
				"int: 2\n",
				"big: 9007199254740993\n",
				"huge: 12345678901234567890\n",
				"zero: 0.0\n",
			},
		},
		{
			controlplane.MarshalFlagsJSON,
			"as json",
			controlplane.FormatJSON,
			[]string{
				`"float": 2.0,`,
				`"int": 2,`,
				`"big": 9007199254740993,`,
				`"huge": 12345678901234567890,`,
				`"zero": 0.0`,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			data, err := tt.marshal(numbersFlags())
			require.NoError(t, err)

			for _, spelled := range tt.wantSpells {
				assert.Contains(t, string(data), spelled)
			}

			got, info, err := controlplane.UnmarshalFlags(data, tt.format)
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
			assert.Equal(t, numbersFlags(), got)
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
			controlplane.FormatYAML,
		},
		{
			"json integer above uint64",
			`{"f":{"metadata":{"k":123456789012345678901234567890}}}`,
			controlplane.FormatJSON,
		},
		{"json float overflow", `{"f":{"metadata":{"k":1e999}}}`, controlplane.FormatJSON},
		{"yaml nan", "f:\n  metadata:\n    k: .nan\n", controlplane.FormatYAML},
		{"yaml infinity", "f:\n  metadata:\n    k: -.inf\n", controlplane.FormatYAML},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, _, err := controlplane.UnmarshalFlags([]byte(tt.data), tt.format)
			require.ErrorIs(t, err, controlplane.ErrDecode)
		})
	}
}

// evaluateWithEngine loads flag bytes with the engine's loader and evaluates the flag "n" for float64 and int.
func evaluateWithEngine(t *testing.T, data []byte, format string) (string, string) {
	t.Helper()

	dtos, err := dto.ConvertToFlagStruct(data, format)
	require.NoError(t, err)

	flag := dtos["n"]
	internal := flag.Convert()
	svc := flagdef.NewService()

	require.NoError(t, internal.IsValid(svc))

	ctx := flagdef.Context{Service: svc}

	floatRes, floatErr := evaluation.Evaluate[float64](
		&internal,
		"n",
		ffcontext.NewEvaluationContext("u"),
		ctx,
		"float64",
		-1,
	)
	intRes, intErr := evaluation.Evaluate[int](&internal, "n", ffcontext.NewEvaluationContext("u"), ctx, "int", -1)

	return describe(floatRes.Value, floatRes.ErrorCode, floatErr), describe(intRes.Value, intRes.ErrorCode, intErr)
}

func describe(value any, code flagdef.ErrorCode, err error) string {
	if err != nil {
		return "error " + code
	}

	return fmt.Sprintf("ok %v", value)
}

// TestEngineSeesTheSameNumbersAfterARoundTrip: Float64Variation on a 2.0 variation and IntVariation on a 2
// variation give the same result before and after a round trip through this package, in YAML and in JSON.
func TestEngineSeesTheSameNumbersAfterARoundTrip(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		source    string
		format    string
		wantFloat string
		wantInt   string
	}{
		{
			"yaml float variation",
			"n:\n  variations:\n    a: 2.0\n    b: 3.5\n  defaultRule:\n    variation: a\n",
			controlplane.FormatYAML,
			resultOK,
			resultOK,
		},
		{
			"yaml int variation",
			"n:\n  variations:\n    a: 2\n    b: 3\n  defaultRule:\n    variation: a\n",
			controlplane.FormatYAML,
			"error TYPE_MISMATCH",
			resultOK,
		},
		{
			"json float variation",
			`{"n":{"variations":{"a":2.0,"b":3.5},"defaultRule":{"variation":"a"}}}`,
			controlplane.FormatJSON,
			resultOK,
			resultOK,
		},
		{
			"json int variation",
			`{"n":{"variations":{"a":2,"b":3},"defaultRule":{"variation":"a"}}}`,
			controlplane.FormatJSON,
			resultOK,
			resultOK,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			beforeFloat, beforeInt := evaluateWithEngine(t, []byte(tt.source), tt.format)
			assert.Equal(t, tt.wantFloat, beforeFloat)
			assert.Equal(t, tt.wantInt, beforeInt)

			flags, _, err := controlplane.UnmarshalFlags([]byte(tt.source), tt.format)
			require.NoError(t, err)

			for _, asJSON := range []bool{false, true} {
				marshal, format := controlplane.MarshalFlags, controlplane.FormatYAML
				if asJSON {
					marshal, format = controlplane.MarshalFlagsJSON, controlplane.FormatJSON
				}

				data, marshalErr := marshal(flags)
				require.NoError(t, marshalErr)

				afterFloat, afterInt := evaluateWithEngine(t, data, format)

				// A YAML source written as JSON loses the int/float spelling for the engine (it reads every JSON
				// number as a float), so only same-format writing must match exactly.
				if format == tt.format {
					assert.Equal(t, beforeFloat, afterFloat, "float64 evaluation of %s", data)
					assert.Equal(t, beforeInt, afterInt, "int evaluation of %s", data)
				} else {
					assert.Equal(t, resultOK, afterInt)
				}
			}
		})
	}
}

// untagged has an exported field without a yaml name: writing it would drop the field silently.
type untagged struct {
	Visible string `yaml:"visible"`
	Hidden  string
}

func TestMarshalRefusesToDropFields(t *testing.T) {
	t.Parallel()

	tests := []struct {
		marshal func(controlplane.Flags) ([]byte, error)
		want    error
		name    string
	}{
		{controlplane.MarshalFlags, controlplane.ErrUnsupportedValue, "yaml"},
		{controlplane.MarshalFlagsJSON, controlplane.ErrUnsupportedValue, "json"},
	}

	flags := controlplane.Flags{"f": {Metadata: map[string]any{"k": untagged{Visible: "a", Hidden: "b"}}}}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, err := tt.marshal(flags)
			require.ErrorIs(t, err, tt.want)
			assert.Contains(t, err.Error(), "f.metadata.k")
		})
	}
}

func TestJSONNumbersAreWrittenAsNumbers(t *testing.T) {
	t.Parallel()

	flags := controlplane.Flags{"f": {Metadata: map[string]any{
		keyInt: json.Number("7"), keyFloat: json.Number("2.5"), "whole": json.Number("2.0"),
		keyHuge: json.Number("12345678901234567890"), keyList: []any{json.Number("1")},
	}}}

	for _, tt := range []struct {
		marshal func(controlplane.Flags) ([]byte, error)
		format  string
	}{{controlplane.MarshalFlags, controlplane.FormatYAML}, {controlplane.MarshalFlagsJSON, controlplane.FormatJSON}} {
		data, err := tt.marshal(flags)
		require.NoError(t, err)

		got, _, err := controlplane.UnmarshalFlags(data, tt.format)
		require.NoError(t, err)
		assert.Equal(t, map[string]any{
			keyInt: 7, keyFloat: 2.5, "whole": 2.0, keyHuge: hugeUnsigned, keyList: []any{1},
		}, got["f"].Metadata, "%s", data)
	}

	for _, bad := range []string{"abc", "", "1e999", "123456789012345678901234567890", "+1", "01", "[1]", "true", "1 "} {
		t.Run("refuses "+bad, func(t *testing.T) {
			t.Parallel()

			_, err := controlplane.MarshalFlags(
				controlplane.Flags{"f": {Metadata: map[string]any{"k": json.Number(bad)}}},
			)
			require.ErrorIs(t, err, controlplane.ErrUnsupportedValue)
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
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := controlplane.ValidateFlags(controlplane.Flags{"f": {
				Variations: tt.variations, DefaultRule: &controlplane.Rule{Percentage: map[string]float64{"a": 1}},
			}})

			if tt.wantValid {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, controlplane.ErrInvalid)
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

			got, _, err := controlplane.UnmarshalManifest([]byte(tt.data))
			if tt.wantErr {
				require.ErrorIs(t, err, controlplane.ErrDecode)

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
		got, _, err := controlplane.UnmarshalFlags([]byte(data), controlplane.FormatYAML)
		require.NoError(t, err)
		assert.Equal(t, map[string]any{"a": stamp, "b": stamp}, got["f"].Metadata)
	})

	t.Run("an anchored string is not a timestamp field", func(t *testing.T) {
		t.Parallel()

		data := "apiVersion: semaphore/v1\nkind: Manifest\ncreatedAt: &d \"" + stamp + "\"\n"
		_, _, err := controlplane.UnmarshalManifest([]byte(data))
		require.ErrorIs(t, err, controlplane.ErrDecode)
	})

	t.Run("a quoted string without an anchor is", func(t *testing.T) {
		t.Parallel()

		data := "apiVersion: semaphore/v1\nkind: Manifest\ncreatedAt: \"" + stamp + "\"\n"
		got, _, err := controlplane.UnmarshalManifest([]byte(data))
		require.NoError(t, err)
		assert.Equal(t, fixtureTime(2).UTC(), got.CreatedAt.UTC())
	})
}
