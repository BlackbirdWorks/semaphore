package validate_test

import (
	"math"
	"testing"
	"time"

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
			keys: map[string]map[string]rich{keyAB: {"c": {Name: good}}, "a": {keyBC: {Name: empty}}},
			want: []string{"m.entries.a.b][c.name|required"},
		},
		{
			name: "first reading invalid, second valid",
			keys: map[string]map[string]rich{keyAB: {"c": {Name: empty}}, "a": {keyBC: {Name: good}}},
			want: []string{"m.entries.a][b.c.name|required"},
		},
		{
			name: "three readings, two invalid",
			keys: map[string]map[string]rich{
				"a][b][c": {"d": {Name: empty}},
				"a":       {"b][c][d": {Name: empty}},
				keyAB:     {keyCD: {Name: good}},
			},
			want: []string{"m.entries.a.b][c][d.name|required", "m.entries.a][b][c.d.name|required"},
		},
		{
			name: "all readings invalid",
			keys: map[string]map[string]rich{
				"a][b][c": {"d": {Name: empty}},
				"a":       {"b][c][d": {Name: empty}},
				keyAB:     {keyCD: {Name: empty}},
			},
			want: []string{
				"m.entries.a.b][c][d.name|required", "m.entries.a][b.c][d.name|required",
				"m.entries.a][b][c.d.name|required",
			},
		},
		{
			name: "a different rule on each reading",
			keys: map[string]map[string]rich{keyAB: {"c": {Name: empty}}, "a": {keyBC: {Name: short}}},
			want: []string{"m.entries.a.b][c.name|min", "m.entries.a][b.c.name|required"},
		},
		{
			name: "the same invalid value under both readings",
			keys: map[string]map[string]rich{keyAB: {"c": {Name: short}}, "a": {keyBC: {Name: short}}},
			want: []string{"m.entries.a.b][c.name|min", "m.entries.a][b.c.name|min"},
		},
		{
			name: "keys that are prefixes of each other",
			keys: map[string]map[string]rich{"a": {"b": {Name: empty}}, keyAB: {"c": {Name: good}}},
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

type waitRow struct {
	Wait span `validate:"min=1s" yaml:"wait"`
}

type scoreRow struct {
	Score float64 `validate:"min=1" yaml:"score"`
}

// A value the library converts (see Validator.Type) is compared as its converted form: the valid reading is never
// named, though the stored type differs from the one that the library reports.
func TestValidator_Validate_AmbiguousKeysConvertedValue(t *testing.T) {
	t.Parallel()

	type waits struct {
		Entries map[string]map[string]waitRow `validate:"dive,dive" yaml:"entries"`
	}

	got, err := newValidator(t).Validate("m", &waits{Entries: map[string]map[string]waitRow{
		keyAB: {"c": {Wait: span(time.Hour)}},
		"a":   {keyBC: {Wait: span(time.Millisecond)}},
	}})
	require.NoError(t, err)
	require.Len(t, got, 1)
	assert.Equal(t, "m.entries.a.b][c.wait", got[0].Path)
}

// A value that equals no stored value (NaN) leaves no reading to pick: every reading stays, so a violation is still
// reported at a path that exists (it may name the neighbour entry), and two of them are reported in turn.
func TestValidator_Validate_AmbiguousKeysNoReadingMatches(t *testing.T) {
	t.Parallel()

	type scores struct {
		Entries map[string]map[string]scoreRow `validate:"dive,dive" yaml:"entries"`
	}

	nan := math.NaN()

	tests := []struct {
		name    string
		entries map[string]map[string]scoreRow
		want    []string
	}{
		{
			name:    "one violation",
			entries: map[string]map[string]scoreRow{keyAB: {"c": {Score: 2}}, "a": {keyBC: {Score: nan}}},
			want:    []string{"m.entries.a][b.c.score"},
		},
		{
			name:    "two violations",
			entries: map[string]map[string]scoreRow{keyAB: {"c": {Score: nan}}, "a": {keyBC: {Score: nan}}},
			want:    []string{"m.entries.a.b][c.score", "m.entries.a][b.c.score"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := newValidator(t).Validate("m", &scores{Entries: tt.entries})
			require.NoError(t, err)

			paths := make([]string, 0, len(got))
			for _, violation := range got {
				paths = append(paths, violation.Path)
			}

			assert.Equal(t, tt.want, paths)
		})
	}
}
