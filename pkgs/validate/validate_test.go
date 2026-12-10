package validate_test

import (
	"cmp"
	"fmt"
	"math/rand/v2"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/blackbirdworks/semaphore/internal/testsecret"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/pkgs/validate"
)

const (
	tagMin       = "min"
	tagHostport  = "hostport"
	tagExcludes  = "excludes"
	tagNoSpace   = "nospace"
	tagNoBlank   = "noblank"
	tagEndpoint  = "endpoint"
	tagPrintable = "printable"
)

type limit struct {
	PerSecond *int `validate:"omitempty,min=1" yaml:"perSecond,omitempty"`
}

type timeouts struct {
	Connect *span `validate:"omitempty,min=1s,max=1m" yaml:"connect,omitempty"`
}

type span time.Duration

type node struct {
	Name string `validate:"required"      yaml:"name"`
	Role string `validate:"oneof=api ops" yaml:"role"`
}

type document struct {
	limit `yaml:",inline"`

	Timeouts *timeouts       `validate:"omitempty"                        yaml:"timeouts"`
	Groups   map[string]node `validate:"dive"                             yaml:"groups"`
	Secret   string          `                                            yaml:"secret"`
	Plain    string          `                                            yaml:"-"`
	Label    string          `validate:"max=3"                                            json:"label"`
	Nodes    []node          `validate:"dive"                             yaml:"nodes"`
	Hosts    []string        `validate:"dive,excludes=@,nospace,hostport" yaml:"hosts"`
	Level    int             `validate:"min=1"                            yaml:"level"`
}

type listed struct {
	Mode  string   `validate:"filled" yaml:"mode"`
	Names []string `validate:"filled" yaml:"names"`
	Num   int      `validate:"filled" yaml:"num"`
}

// filled refuses what required lets through: an empty list.
func TestNew_Filled(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		wantPaths []string
		value     listed
	}{
		{name: "all set", value: listed{Names: []string{"a"}, Mode: "m", Num: 0}},
		{
			name:      "an empty non-nil list",
			value:     listed{Names: []string{}, Mode: "m", Num: 0},
			wantPaths: []string{"names"},
		},
		{name: "everything unset", value: listed{}, wantPaths: []string{"mode", "names"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := newValidator(t).Validate("", &tt.value)
			require.NoError(t, err)

			var paths []string
			for _, violation := range got {
				paths = append(paths, violation.Path)
				assert.Equal(t, "filled", violation.Tag)
			}

			assert.Equal(t, tt.wantPaths, paths)
		})
	}
}

func newValidator(t *testing.T) *validate.Validator {
	t.Helper()

	checker := validate.New()

	checker.Type(func(field reflect.Value) any { return time.Duration(field.Int()) }, span(0))

	return checker
}

// Every violation carries the path of its key in the repository format, the failing tag and its parameter.
func TestValidator_Validate_Paths(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		wantPaths []string
		wantTags  []string
		value     document
	}{
		{
			name:      "a clean document",
			value:     document{Level: 1},
			wantPaths: nil,
			wantTags:  nil,
		},
		{
			name:      "a slice index in brackets",
			value:     document{Level: 1, Nodes: []node{{Name: "a", Role: "api"}, {Name: "", Role: "api"}}},
			wantPaths: []string{"doc.nodes[1].name"},
			wantTags:  []string{"required"},
		},
		{
			name:      "a map key after a dot",
			value:     document{Level: 1, Groups: map[string]node{"east": {Name: "a", Role: "x"}}},
			wantPaths: []string{"doc.groups.east.role"},
			wantTags:  []string{"oneof"},
		},
		{
			name:      "a pointer to a struct and a named duration",
			value:     document{Level: 1, Timeouts: &timeouts{Connect: new(span(time.Millisecond))}},
			wantPaths: []string{"doc.timeouts.connect"},
			wantTags:  []string{tagMin},
		},
		{
			name:      "an inline struct has no segment of its own",
			value:     document{Level: 1, limit: limit{PerSecond: new(0)}},
			wantPaths: []string{"doc.perSecond"},
			wantTags:  []string{tagMin},
		},
		{
			name:      "the json name when there is no yaml name",
			value:     document{Level: 1, Label: "long"},
			wantPaths: []string{"doc.label"},
			wantTags:  []string{"max"},
		},
		{
			name:      "a rule of each element of a list",
			value:     document{Level: 1, Hosts: []string{"a:1", "u:p@a:1", "a b:1", "a:0", "a:01", "a"}},
			wantPaths: []string{"doc.hosts[1]", "doc.hosts[2]", "doc.hosts[3]", "doc.hosts[4]", "doc.hosts[5]"},
			wantTags:  []string{tagExcludes, tagNoSpace, tagHostport, tagHostport, tagHostport},
		},
		{
			name:      "several violations in field order",
			value:     document{},
			wantPaths: []string{"doc.level"},
			wantTags:  []string{tagMin},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := newValidator(t).Validate("doc", &tt.value)
			require.NoError(t, err)

			var paths, tags []string
			for _, violation := range got {
				paths = append(paths, violation.Path)
				tags = append(tags, violation.Tag)
			}

			assert.Equal(t, tt.wantPaths, paths)
			assert.Equal(t, tt.wantTags, tags)
		})
	}
}

// A message is made from the rule and its parameter, and never holds the value that broke it.
func TestValidator_Validate_Detail(t *testing.T) {
	t.Parallel()

	secret := testsecret.Decode("aHVudGVyMi1kby1ub3QtcHJpbnQ=")

	tests := []struct {
		name       string
		wantDetail string
		wantParam  string
		value      document
	}{
		{name: "min", value: document{Level: 0}, wantDetail: "expected at least 1", wantParam: "1"},
		{name: "max", value: document{Level: 1, Label: secret}, wantDetail: "expected at most 3", wantParam: "3"},
		{
			name:       "oneof",
			value:      document{Level: 1, Nodes: []node{{Name: "n", Role: secret}}},
			wantDetail: "allowed values: api or ops", wantParam: "api ops",
		},
		{
			name:       "a rule of this package",
			value:      document{Level: 1, Hosts: []string{secret + "@h:1"}},
			wantDetail: "credentials in the address are not allowed", wantParam: "@",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := newValidator(t).Validate("", &tt.value)
			require.NoError(t, err)
			require.Len(t, got, 1)

			assert.Equal(t, tt.wantDetail, got[0].Detail)
			assert.Equal(t, tt.wantParam, got[0].Param)
			assert.NotContains(t, got[0].Detail, secret)
			assert.NotContains(t, got[0].Path, secret)
		})
	}
}

// The rules of the package, one table row for each accepted and refused spelling.
func TestNew_Rules(t *testing.T) {
	t.Parallel()

	tests := []struct {
		tag        string
		value      string
		wantDetail string
		wantPass   bool
	}{
		{tag: tagHostport, value: "example.com:80", wantPass: true},
		{tag: tagHostport, value: "[::1]:6379", wantPass: true},
		{tag: tagHostport, value: ":80"},
		{tag: tagHostport, value: "h:0"},
		{tag: tagHostport, value: "h:65536"},
		{tag: tagHostport, value: "h:+80"},
		{tag: tagHostport, value: "h:080"},
		{tag: tagHostport, value: "h"},
		{tag: tagEndpoint, value: "collector:4317", wantPass: true},
		{tag: tagEndpoint, value: "https://collector:4318/v1", wantPass: true},
		{tag: tagEndpoint, value: "collector:04317", wantDetail: "expected host:port"},
		{tag: tagEndpoint, value: "u@collector:4317", wantDetail: "credentials in the address are not allowed"},
		{tag: tagEndpoint, value: "ftp://collector", wantDetail: "expected an http or https URL"},
		{
			tag: tagEndpoint, value: "https://u:p@collector",
			wantDetail: "credentials in the URL are not allowed, use a secret reference",
		},
		{tag: "excludes=@", value: "h:1", wantPass: true},
		{tag: "excludes=@", value: "u@h:1"},
		{tag: tagNoBlank, value: "a\u00a0b", wantPass: true},
		{tag: tagNoBlank, value: "a\tb"},
		{tag: tagNoBlank, value: "a b"},
		{tag: tagNoSpace, value: "a-b", wantPass: true},
		{tag: tagNoSpace, value: "a b"},
		{tag: tagPrintable, value: "master", wantPass: true},
		{tag: tagPrintable, value: "ma ster"},
		{tag: tagPrintable, value: "ma\x01ster"},
	}

	for _, tt := range tests {
		t.Run(tt.tag+"/"+tt.value, func(t *testing.T) {
			t.Parallel()

			typ := reflect.StructOf([]reflect.StructField{{
				Name: "Value", Type: reflect.TypeFor[string](),
				Tag: reflect.StructTag(`yaml:"value" validate:"omitempty,` + tt.tag + `"`),
			}})
			value := reflect.New(typ)
			value.Elem().Field(0).SetString(tt.value)

			got, err := newValidator(t).Validate("p", value.Interface())
			require.NoError(t, err)

			if tt.wantPass {
				assert.Empty(t, got)

				return
			}

			require.Len(t, got, 1)

			wantTag, _, _ := strings.Cut(tt.tag, "=")
			if wantTag == tagEndpoint {
				assert.True(t, strings.HasPrefix(got[0].Tag, tagEndpoint), "the part of the alias that failed")
				assert.Equal(t, tt.wantDetail, got[0].Detail)
			} else {
				assert.Equal(t, wantTag, got[0].Tag)
			}

			assert.Equal(t, "p.value", got[0].Path)
		})
	}
}

type pair struct {
	Names []string `yaml:"names"`
	Max   int      `yaml:"max"`
	Min   int      `yaml:"min"`
}

type holder struct {
	Items []pair `validate:"dive" yaml:"items"`
}

// pairChecker is a validator whose struct-level rule on pair is strict about the number of names when asked to.
func pairChecker(t *testing.T, strict bool) *validate.Validator {
	t.Helper()

	checker := newValidator(t)

	validate.Struct(checker, func(value *pair, report validate.Report) {
		if value.Min > value.Max {
			report("min", "above_max", "")
		}

		if strict && len(value.Names) > 1 {
			report("names[1]", "strict_names", "1")
		}
	})
	checker.Message("above_max", "expected at most max")
	checker.Message("strict_names", "at most {param} name")

	return checker
}

// A struct-level rule reports at any key below the struct, whatever its depth in the document.
func TestStruct(t *testing.T) {
	t.Parallel()

	value := holder{Items: []pair{{Min: 1, Max: 2, Names: []string{"a", "b"}}, {Min: 3, Max: 2}}}

	lax, err := pairChecker(t, false).Validate("h", &value)
	require.NoError(t, err)
	require.Len(t, lax, 1)
	assert.Equal(t, "h.items[1].min", lax[0].Path)
	assert.Equal(t, "above_max", lax[0].Tag)
	assert.Equal(t, "expected at most max", lax[0].Detail)

	strict, err := pairChecker(t, true).Validate("h", &value)
	require.NoError(t, err)
	require.Len(t, strict, 2)
	assert.Equal(t, "h.items[0].names[1]", strict[0].Path)
	assert.Equal(t, "at most 1 name", strict[0].Detail)
}

// Tag and Validate refuse what they cannot use.
func TestValidator_Errors(t *testing.T) {
	t.Parallel()

	checker := newValidator(t)

	_, err := checker.Validate("", 42)
	require.ErrorIs(t, err, validate.ErrValidation)

	unknown := reflect.New(reflect.StructOf([]reflect.StructField{{
		Name: "Unknown", Type: reflect.TypeFor[string](), Tag: reflect.StructTag(`validate:"nosuchtag"`),
	}}))

	got, err := checker.Validate("", unknown.Interface())
	assert.Empty(t, got)
	require.ErrorIs(t, err, validate.ErrValidation)
}

type ranged struct {
	Span  *span `validate:"omitempty,min=1s,max=1m" yaml:"span"`
	Count int   `validate:"min=0,max=20"            yaml:"count"`
}

// a field with a min and a max states both ends of a range, for a duration and for a number.
func TestValidator_Validate_Range(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		wantPath   string
		wantDetail string
		value      ranged
	}{
		{
			name:       "a duration below",
			value:      ranged{Span: new(span(time.Millisecond))},
			wantPath:   "r.span",
			wantDetail: "expected a duration from 1s to 1m",
		},
		{
			name:       "a duration above",
			value:      ranged{Span: new(span(time.Hour))},
			wantPath:   "r.span",
			wantDetail: "expected a duration from 1s to 1m",
		},
		{
			name:       "a number above",
			value:      ranged{Count: 21},
			wantPath:   "r.count",
			wantDetail: "expected an integer from 0 to 20",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := newValidator(t).Validate("r", &tt.value)
			require.NoError(t, err)
			require.NotEmpty(t, got)
			assert.Equal(t, tt.wantPath, got[0].Path)
			assert.Equal(t, tt.wantDetail, got[0].Detail)
		})
	}
}

// A rule that cannot be registered is reported by the next Validate, not at registration.
func TestValidator_SetupError(t *testing.T) {
	t.Parallel()

	checker := newValidator(t)
	checker.Tag("", "x", func(reflect.Value, string) bool { return true })

	got, err := checker.Validate("", &document{})
	assert.Empty(t, got)
	require.ErrorIs(t, err, validate.ErrValidation)
}

// The linter accepts a custom name in a validate tag only when .golangci.yml lists it: the names this package registers
// must all be there.
func TestTags_ListedForTheLinter(t *testing.T) {
	t.Parallel()

	raw, err := os.ReadFile("../../.golangci.yml")
	require.NoError(t, err)

	var config struct {
		Linters struct {
			Settings struct {
				Revive struct {
					Rules []struct {
						Name      string   `yaml:"name"`
						Arguments []string `yaml:"arguments"`
					} `yaml:"rules"`
				} `yaml:"revive"`
			} `yaml:"settings"`
		} `yaml:"linters"`
	}

	require.NoError(t, yaml.Unmarshal(raw, &config))

	var listed []string

	for _, rule := range config.Linters.Settings.Revive.Rules {
		if rule.Name != "struct-tag" {
			continue
		}

		for _, argument := range rule.Arguments {
			if key, options, _ := strings.Cut(argument, ","); key == validate.TagName {
				listed = strings.Split(options, ",")
			}
		}
	}

	require.NotEmpty(t, listed, "struct-tag of revive has no list for the validate key")

	for _, name := range validate.Tags() {
		assert.Contains(t, listed, name)
	}
}

type choices struct {
	One   string `validate:"oneof=a"     yaml:"one"`
	Three string `validate:"oneof=a b c" yaml:"three"`
}

// A oneof detail lists the values with commas and a final "or".
func TestValidator_Validate_OneofList(t *testing.T) {
	t.Parallel()

	got, err := newValidator(t).Validate("", &choices{One: "x", Three: "x"})
	require.NoError(t, err)
	require.Len(t, got, 2)
	assert.Equal(t, "allowed values: a", got[0].Detail)
	assert.Equal(t, "allowed values: a, b or c", got[1].Detail)
}

type entry struct {
	Name string `validate:"required" yaml:"name"`
}

type mapped struct {
	Entries map[string]entry `validate:"dive" yaml:"entries"`
}

// The violations come out sorted by path, whatever the order of a map: a file gives the same errors every time.
func TestValidator_Validate_OrderIsStable(t *testing.T) {
	t.Parallel()

	value := mapped{Entries: map[string]entry{}}
	for _, key := range []string{"h", "b", "e", "a", "g", "c", "f", "d", "i", "j"} {
		value.Entries[key] = entry{}
	}

	want := []string{
		"m.entries.a.name", "m.entries.b.name", "m.entries.c.name", "m.entries.d.name", "m.entries.e.name",
		"m.entries.f.name", "m.entries.g.name", "m.entries.h.name", "m.entries.i.name", "m.entries.j.name",
	}

	checker := newValidator(t)

	for range 200 {
		got, err := checker.Validate("m", &value)
		require.NoError(t, err)

		paths := make([]string, 0, len(got))
		for _, violation := range got {
			paths = append(paths, violation.Path)
		}

		require.Equal(t, want, paths)
	}
}

// A key of a map may hold brackets: the path says it as it is.
func TestValidator_Validate_KeysWithBrackets(t *testing.T) {
	t.Parallel()

	tests := []struct {
		key  string
		want string
	}{
		{key: "a]b", want: "m.entries.a]b.name"},
		{key: "a[0]", want: "m.entries.a[0].name"},
		{key: "[x]", want: "m.entries.[x].name"},
		{key: "plain", want: "m.entries.plain.name"},
		{key: "a].b", want: "m.entries.a].b.name"},
		{key: "x[y].z", want: "m.entries.x[y].z.name"},
		{key: "a.b", want: "m.entries.a.b.name"},
		{key: "]", want: "m.entries.].name"},
		{key: "[", want: "m.entries.[.name"},
		{key: "[]", want: "m.entries.[].name"},
		{key: ".", want: "m.entries...name"},
		{key: "..", want: "m.entries....name"},
		{key: "", want: "m.entries..name"},
		{key: `a"x`, want: `m.entries.a"x.name`},
		{key: "é\u00a0", want: "m.entries.é\u00a0.name"},
		{key: "a].b].c", want: "m.entries.a].b].c.name"},
	}

	for _, tt := range tests {
		t.Run(tt.key, func(t *testing.T) {
			t.Parallel()

			got, err := newValidator(t).Validate("m", &mapped{Entries: map[string]entry{tt.key: {}}})
			require.NoError(t, err)
			require.Len(t, got, 1)
			assert.Equal(t, tt.want, got[0].Path)
		})
	}
}

type entryList struct {
	Items []entry `validate:"dive" yaml:"items"`
}

// A list index is ordered as a number: [2] comes before [12], whatever the number of digits.
func TestValidator_Validate_ListIndexesAreNumeric(t *testing.T) {
	t.Parallel()

	list := make([]entry, 13)
	value := &entryList{Items: list}

	got, err := newValidator(t).Validate("p", value)
	require.NoError(t, err)

	paths := make([]string, 0, len(got))
	for _, violation := range got {
		paths = append(paths, violation.Path)
	}

	want := make([]string, 0, len(list))
	for i := range list {
		want = append(want, fmt.Sprintf("p.items[%d].name", i))
	}

	assert.Equal(t, want, paths)
}

// Two keys of one map, one of them the beginning of the other with brackets, are each named by their own key.
func TestValidator_Validate_KeysThatContainOtherKeys(t *testing.T) {
	t.Parallel()

	got, err := newValidator(t).Validate("m", &mapped{Entries: map[string]entry{"a": {}, "a].b": {}, "a]": {}}})
	require.NoError(t, err)

	paths := make([]string, 0, len(got))
	for _, violation := range got {
		paths = append(paths, violation.Path)
	}

	assert.Equal(t, []string{"m.entries.a.name", "m.entries.a].b.name", "m.entries.a].name"}, paths)
}

type aliased struct {
	Mode string `validate:"overflow" yaml:"mode"`
}

// A violation of an alias names the rule inside it, with its text and its parameter.
func TestValidator_Alias(t *testing.T) {
	t.Parallel()

	checker := newValidator(t)
	checker.Alias("overflow", "oneof=a b")

	got, err := checker.Validate("", &aliased{Mode: "c"})
	require.NoError(t, err)
	require.Len(t, got, 1)
	assert.Equal(t, "oneof", got[0].Tag)
	assert.Equal(t, "a b", got[0].Param)
	assert.Equal(t, "allowed values: a or b", got[0].Detail)
}

type nestedMaps struct {
	Entries map[string]map[string]entry `validate:"dive,dive" yaml:"entries"`
}

// A map of maps gives the path with one dot between the keys.
func TestValidator_Validate_NestedMaps(t *testing.T) {
	t.Parallel()

	got, err := newValidator(t).Validate("m", &nestedMaps{Entries: map[string]map[string]entry{"a": {"b": {}}}})
	require.NoError(t, err)
	require.Len(t, got, 1)
	assert.Equal(t, "m.entries.a.b.name", got[0].Path)
}

// refToken is a piece of a path for the reference order: a number (an index in brackets, zeros ignored) or a byte.
type refToken struct {
	text  string
	value string
	isNum bool
}

func refTokens(path string) []refToken {
	var out []refToken

	for pos := 0; pos < len(path); pos++ {
		if pos > 0 && path[pos-1] == '[' && path[pos] >= '0' && path[pos] <= '9' {
			end := pos
			for end < len(path) && path[end] >= '0' && path[end] <= '9' {
				end++
			}

			digits := strings.TrimLeft(path[pos:end], "0")
			if digits == "" {
				digits = "0"
			}

			out = append(out, refToken{isNum: true, value: digits})
			pos = end - 1

			continue
		}

		out = append(out, refToken{text: path[pos : pos+1]})
	}

	return out
}

func refCompare(left, right string) int {
	leftTokens, rightTokens := refTokens(left), refTokens(right)

	for i := range min(len(leftTokens), len(rightTokens)) {
		lhs, rhs := leftTokens[i], rightTokens[i]

		var order int

		switch {
		case lhs.isNum && rhs.isNum:
			order = cmp.Or(cmp.Compare(len(lhs.value), len(rhs.value)), cmp.Compare(lhs.value, rhs.value))
		case lhs.isNum:
			order = cmp.Compare(lhs.value[:1], rhs.text)
		case rhs.isNum:
			order = cmp.Compare(lhs.text, rhs.value[:1])
		default:
			order = cmp.Compare(lhs.text, rhs.text)
		}

		if order != 0 {
			return order
		}
	}

	return cmp.Or(cmp.Compare(len(leftTokens), len(rightTokens)), cmp.Compare(left, right))
}

// The order of the violations is total and does not depend on the order in which the library finds them: random keys
// with leading zeros, long digit runs and keys that hold other paths give one list each time, sorted like the
// reference.
func TestValidator_Validate_OrderIsTotal(t *testing.T) {
	t.Parallel()

	rng := rand.New(rand.NewPCG(1, 2))
	pieces := []string{"a", "[", "]", "0", "00", "000001", "1", "12", "9", "123456789012345678901234", ".name", "."}

	for round := range 30 {
		keys := map[string]entry{}

		for len(keys) < 40 {
			var key strings.Builder
			for range 1 + rng.IntN(6) {
				_, _ = key.WriteString(pieces[rng.IntN(len(pieces))])
			}

			keys[key.String()] = entry{}
		}

		checker := newValidator(t)

		var first []string

		for run := range 10 {
			got, err := checker.Validate("m", &mapped{Entries: keys})
			require.NoError(t, err)

			paths := make([]string, 0, len(got))
			for _, violation := range got {
				paths = append(paths, violation.Path)
			}

			if run == 0 {
				first = paths

				continue
			}

			require.Equal(t, first, paths, "round %d: the same list on every run", round)
		}

		for i := 1; i < len(first); i++ {
			assert.LessOrEqual(
				t,
				refCompare(first[i-1], first[i]),
				0,
				"round %d: %q before %q",
				round,
				first[i-1],
				first[i],
			)
		}
	}
}

// Two paths that are equal once their zeros are gone, and one that goes on after the other ends, are ordered.
func TestValidator_Validate_OrderOfPathsThatEndAtDifferentPlaces(t *testing.T) {
	t.Parallel()

	for range 20 {
		got, err := newValidator(t).Validate("m", &mapped{Entries: map[string]entry{
			"a[000001]": {}, "a[1].name": {}, "a[01]": {}, "a[1]": {},
		}})
		require.NoError(t, err)

		paths := make([]string, 0, len(got))
		for _, violation := range got {
			paths = append(paths, violation.Path)
		}

		assert.Equal(t, []string{
			"m.entries.a[000001].name", "m.entries.a[01].name", "m.entries.a[1].name", "m.entries.a[1].name.name",
		}, paths)
	}
}
