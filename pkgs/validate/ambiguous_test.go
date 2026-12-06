package validate_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/validate"
)

type rich struct {
	Name string `validate:"required,min=3" yaml:"name"`
}

type richMaps struct {
	Entries map[string]map[string]rich `validate:"dive,dive" yaml:"entries"`
}

type richList struct {
	Items []rich `validate:"dive" yaml:"items"`
}

// Keys that hold "][" give one namespace for more than one entry: each violation is named by the entry whose value
// the library reported, never by a valid entry, and none is dropped.
func TestValidator_Validate_AmbiguousKeys(t *testing.T) {
	t.Parallel()

	const (
		empty = ""
		short = "x"
		good  = "good"
	)

	tests := []struct {
		name string
		keys map[string]map[string]rich
		want []string
	}{
		{
			name: "second reading invalid, first valid",
			keys: map[string]map[string]rich{"a][b": {"c": {Name: good}}, "a": {"b][c": {Name: empty}}},
			want: []string{"m.entries.a.b][c.name|required"},
		},
		{
			name: "first reading invalid, second valid",
			keys: map[string]map[string]rich{"a][b": {"c": {Name: empty}}, "a": {"b][c": {Name: good}}},
			want: []string{"m.entries.a][b.c.name|required"},
		},
		{
			name: "three readings, two invalid",
			keys: map[string]map[string]rich{
				"a][b][c": {"d": {Name: empty}},
				"a":       {"b][c][d": {Name: empty}},
				"a][b":    {"c][d": {Name: good}},
			},
			want: []string{"m.entries.a.b][c][d.name|required", "m.entries.a][b][c.d.name|required"},
		},
		{
			name: "all readings invalid",
			keys: map[string]map[string]rich{
				"a][b][c": {"d": {Name: empty}},
				"a":       {"b][c][d": {Name: empty}},
				"a][b":    {"c][d": {Name: empty}},
			},
			want: []string{
				"m.entries.a.b][c][d.name|required", "m.entries.a][b.c][d.name|required",
				"m.entries.a][b][c.d.name|required",
			},
		},
		{
			name: "a different rule on each reading",
			keys: map[string]map[string]rich{"a][b": {"c": {Name: empty}}, "a": {"b][c": {Name: short}}},
			want: []string{"m.entries.a.b][c.name|min", "m.entries.a][b.c.name|required"},
		},
		{
			name: "the same invalid value under both readings",
			keys: map[string]map[string]rich{"a][b": {"c": {Name: short}}, "a": {"b][c": {Name: short}}},
			want: []string{"m.entries.a.b][c.name|min", "m.entries.a][b.c.name|min"},
		},
		{
			name: "keys that are prefixes of each other",
			keys: map[string]map[string]rich{"a": {"b": {Name: empty}}, "a][b": {"c": {Name: good}}},
			want: []string{"m.entries.a.b.name|required"},
		},
		{
			name: "empty keys",
			keys: map[string]map[string]rich{"": {"": {Name: empty}, "][": {Name: good}}, "][": {"": {Name: empty}}},
			want: []string{"m.entries...name|required", "m.entries.][..name|required"},
		},
		{
			name: "no brackets",
			keys: map[string]map[string]rich{"a": {"b": {Name: short}}, "c": {"d": {Name: empty}}},
			want: []string{"m.entries.a.b.name|min", "m.entries.c.d.name|required"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := newValidator(t).Validate("m", &richMaps{Entries: tt.keys})
			require.NoError(t, err)

			lines := make([]string, 0, len(got))
			for _, violation := range got {
				lines = append(lines, violation.Path+"|"+violation.Tag)
			}

			assert.Equal(t, tt.want, lines)
		})
	}
}

// Two rules that fail on one path come out in the order of path, rule and parameter, every time.
func TestValidator_Validate_RulesOnOnePathAreOrdered(t *testing.T) {
	t.Parallel()

	checker := newValidator(t)
	validate.Struct(checker, func(_ *richList, report validate.Report) {
		report("items[0].name", "zeta", "2")
		report("items[0].name", "alpha", "9")
		report("items[0].name", "zeta", "1")
		report("items[0].name", "alpha", "10")
	})
	checker.Message("zeta", "z")
	checker.Message("alpha", "a")

	want := []string{"alpha=10", "alpha=9", "zeta=1", "zeta=2"}

	for range 200 {
		got, err := checker.Validate("m", &richList{Items: []rich{{Name: "fine"}}})
		require.NoError(t, err)

		lines := make([]string, 0, len(got))
		for _, violation := range got {
			lines = append(lines, violation.Tag+"="+violation.Param)
		}

		require.Equal(t, want, lines)
	}
}
