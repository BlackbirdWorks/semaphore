package validate_test

import (
	"io"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/validate"
)

const (
	keyAB = "a][b"
	keyBC = "b][c"
	keyCD = "c][d"
)

// secretYAML decodes itself: the names below it are not Go fields.
type secretYAML struct{ Raw string }

func (s *secretYAML) UnmarshalYAML(decode func(any) error) error {
	return decode(&s.Raw)
}

// secretText decodes itself from text.
type secretText struct{ Raw string }

func (s *secretText) UnmarshalText(text []byte) error {
	if len(text) == 0 {
		return io.ErrUnexpectedEOF
	}

	s.Raw = string(text)

	return nil
}

// hidden has no exported field.
type hidden struct{ raw string }

func (h hidden) Raw() string { return h.raw }

// plainValue has exported fields and no decoder: not opaque.
type plainValue struct {
	Inner string `yaml:"inner"`
}

type opaqueHolder struct {
	YAML   map[string]secretYAML `yaml:"yaml"`
	Text   map[string]secretText `yaml:"text"`
	Hidden map[string]hidden     `yaml:"hidden"`
	Plain  map[string]plainValue `yaml:"plain"`
}

func TestValidator_Validate_OpaqueTypes(t *testing.T) {
	t.Parallel()

	tests := []struct {
		value  opaqueHolder
		name   string
		report string
		want   string
	}{
		{
			name: "decoder yaml", report: "yaml[k].any.deeper", want: "m.yaml.k.any.deeper",
			value: opaqueHolder{YAML: map[string]secretYAML{"k": {}}},
		},
		{
			name: "decoder text", report: "text[k].any", want: "m.text.k.any",
			value: opaqueHolder{Text: map[string]secretText{"k": {}}},
		},
		{
			name: "no exported field", report: "hidden[k].any", want: "m.hidden.k.any",
			value: opaqueHolder{Hidden: map[string]hidden{"k": {}}},
		},
		{
			name: "opaque below a key that holds brackets", report: "yaml[a][b].any", want: "m.yaml.a][b.any",
			value: opaqueHolder{YAML: map[string]secretYAML{keyAB: {}}},
		},
		{
			name: "not opaque: the name is a field", report: "plain[k].inner", want: "m.plain.k.inner",
			value: opaqueHolder{Plain: map[string]plainValue{"k": {}}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			checker := newValidator(t)
			validate.Struct(checker, func(_ *opaqueHolder, report validate.Report) { report(tt.report, "bad", "") })
			checker.Message("bad", "bad")

			got, err := checker.Validate("m", &tt.value)
			require.NoError(t, err)
			require.Len(t, got, 1)
			assert.Equal(t, tt.want, got[0].Path)
		})
	}
}

// The key that the namespace spells and below which the field exists is the key: the longest spelling that fits comes
// first, and the shorter key is taken when the longer one has no such field.
func TestValidator_Validate_LongestKeyFirst(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		keys map[string]map[string]entry
		want []string
	}{
		{
			name: "prefix of another key", keys: map[string]map[string]entry{"a": {"b": {}}, keyAB: {"c": {}}},
			want: []string{"m.entries.a.b.name", "m.entries.a][b.c.name"},
		},
		{
			name: "bracket in the inner key", keys: map[string]map[string]entry{"a": {keyBC: {}}},
			want: []string{"m.entries.a.b][c.name"},
		},
		{
			name: "brackets in both", keys: map[string]map[string]entry{keyAB: {keyCD: {}}},
			want: []string{"m.entries.a][b.c][d.name"},
		},
		{
			name: "empty keys", keys: map[string]map[string]entry{"": {"": {}}},
			want: []string{"m.entries...name"},
		},
		{
			name: "empty inner key", keys: map[string]map[string]entry{"a": {"": {}}},
			want: []string{"m.entries.a..name"},
		},
		{
			name: "one namespace, two readings: each gets its own path",
			keys: map[string]map[string]entry{keyAB: {"c": {}}, "a": {keyBC: {}}},
			want: []string{"m.entries.a.b][c.name", "m.entries.a][b.c.name"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := newValidator(t).Validate("m", &nestedMaps{Entries: tt.keys})
			require.NoError(t, err)

			paths := make([]string, 0, len(got))
			for _, violation := range got {
				paths = append(paths, violation.Path)
			}

			assert.ElementsMatch(t, tt.want, paths)
		})
	}
}
