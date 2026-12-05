package validate_test

import (
	"context"
	"reflect"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/validate"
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
	limit    `yaml:",inline"`
	Nodes    []node          `validate:"dive"                          yaml:"nodes"`
	Groups   map[string]node `validate:"dive"                          yaml:"groups"`
	Timeouts *timeouts       `validate:"omitempty"                     yaml:"timeouts"`
	Secret   string          `yaml:"secret"`
	Hosts    []string        `validate:"dive,nocreds,nospace,hostport" yaml:"hosts"`
	Plain    string          `yaml:"-"`
	Label    string          `json:"label"                             validate:"max=3"`
	Level    int             `validate:"min=1"                         yaml:"level"`
}

type listed struct {
	Names []string `validate:"filled" yaml:"names"`
	Mode  string   `validate:"filled" yaml:"mode"`
	Num   int      `validate:"filled" yaml:"num"`
}

// filled refuses what required lets through: an empty list.
func TestNew_Filled(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		value     listed
		wantPaths []string
	}{
		{name: "all set", value: listed{Names: []string{"a"}, Mode: "m", Num: 0}},
		{name: "an empty non-nil list", value: listed{Names: []string{}, Mode: "m", Num: 0}, wantPaths: []string{"names"}},
		{name: "everything unset", value: listed{}, wantPaths: []string{"names", "mode"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := newValidator(t).Validate(context.Background(), "", &tt.value)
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

	checker, err := validate.New()
	require.NoError(t, err)

	checker.Type(func(field reflect.Value) any { return time.Duration(field.Int()) }, span(0))

	return checker
}

// Every violation carries the path of its key in the repository format, the failing tag and its parameter.
func TestValidator_Validate_Paths(t *testing.T) {
	t.Parallel()

	tests := []struct {
		value     document
		name      string
		wantPaths []string
		wantTags  []string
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
			value:     document{Level: 1, Timeouts: &timeouts{Connect: ptr(span(time.Millisecond))}},
			wantPaths: []string{"doc.timeouts.connect"},
			wantTags:  []string{"min"},
		},
		{
			name:      "an inline struct has no segment of its own",
			value:     document{Level: 1, limit: limit{PerSecond: ptr(0)}},
			wantPaths: []string{"doc.perSecond"},
			wantTags:  []string{"min"},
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
			wantTags:  []string{"nocreds", "nospace", "hostport", "hostport", "hostport"},
		},
		{
			name:      "several violations in field order",
			value:     document{},
			wantPaths: []string{"doc.level"},
			wantTags:  []string{"min"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := newValidator(t).Validate(context.Background(), "doc", &tt.value)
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

	const secret = "hunter2-do-not-print"

	tests := []struct {
		value      document
		name       string
		wantDetail string
		wantParam  string
	}{
		{name: "min", value: document{Level: 0}, wantDetail: "expected at least 1", wantParam: "1"},
		{name: "max", value: document{Level: 1, Label: secret}, wantDetail: "expected at most 3", wantParam: "3"},
		{
			name:       "oneof",
			value:      document{Level: 1, Nodes: []node{{Name: "n", Role: secret}}},
			wantDetail: "allowed values: api ops", wantParam: "api ops",
		},
		{
			name:       "a rule of this package",
			value:      document{Level: 1, Hosts: []string{secret + "@h:1"}},
			wantDetail: "credentials in the address are not allowed",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := newValidator(t).Validate(context.Background(), "", &tt.value)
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
		tag      string
		value    string
		wantPass bool
	}{
		{tag: "hostport", value: "example.com:80", wantPass: true},
		{tag: "hostport", value: "[::1]:6379", wantPass: true},
		{tag: "hostport", value: ":80"},
		{tag: "hostport", value: "h:0"},
		{tag: "hostport", value: "h:65536"},
		{tag: "hostport", value: "h:+80"},
		{tag: "hostport", value: "h:080"},
		{tag: "hostport", value: "h"},
		{tag: "nocreds", value: "h:1", wantPass: true},
		{tag: "nocreds", value: "u@h:1"},
		{tag: "nospace", value: "a-b", wantPass: true},
		{tag: "nospace", value: "a b"},
		{tag: "noblank", value: "a b", wantPass: true},
		{tag: "noblank", value: "a\tb"},
		{tag: "printable", value: "master", wantPass: true},
		{tag: "printable", value: "ma ster"},
		{tag: "printable", value: "ma\x01ster"},
		{tag: "httpurl", value: "https://h/x", wantPass: true},
		{tag: "httpurl", value: "ftp://h/x"},
		{tag: "httpurl", value: "https://"},
		{tag: "nouserinfo", value: "https://h/x", wantPass: true},
		{tag: "nouserinfo", value: "https://u:p@h/x"},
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

			got, err := newValidator(t).Validate(context.Background(), "p", value.Interface())
			require.NoError(t, err)

			if tt.wantPass {
				assert.Empty(t, got)

				return
			}

			require.Len(t, got, 1)
			assert.Equal(t, tt.tag, got[0].Tag)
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

// A struct-level rule reports at any key below the struct, and reads the context of the call.
func TestStruct(t *testing.T) {
	t.Parallel()

	type ctxKey struct{}

	checker := newValidator(t)

	validate.Struct(checker, func(ctx context.Context, value pair, report validate.Report) {
		if value.Min > value.Max {
			report("min", "above_max", "")
		}

		if strict, _ := ctx.Value(ctxKey{}).(bool); strict && len(value.Names) > 1 {
			report("names[1]", "strict_names", "1")
		}
	})
	checker.Message("above_max", "expected at most max")
	checker.Message("strict_names", "at most {param} name")

	value := holder{Items: []pair{{Min: 1, Max: 2, Names: []string{"a", "b"}}, {Min: 3, Max: 2}}}

	lax, err := checker.Validate(context.Background(), "h", &value)
	require.NoError(t, err)
	require.Len(t, lax, 1)
	assert.Equal(t, "h.items[1].min", lax[0].Path)
	assert.Equal(t, "above_max", lax[0].Tag)
	assert.Equal(t, "expected at most max", lax[0].Detail)

	strict, err := checker.Validate(context.WithValue(context.Background(), ctxKey{}, true), "h", &value)
	require.NoError(t, err)
	require.Len(t, strict, 2)
	assert.Equal(t, "h.items[0].names[1]", strict[0].Path)
	assert.Equal(t, "at most 1 name", strict[0].Detail)
}

// Tag and Validate refuse what they cannot use.
func TestValidator_Errors(t *testing.T) {
	t.Parallel()

	checker := newValidator(t)

	err := checker.Tag("", "x", func(context.Context, reflect.Value) bool { return true })
	require.ErrorIs(t, err, validate.ErrValidation)

	_, err = checker.Validate(context.Background(), "", 42)
	require.ErrorIs(t, err, validate.ErrValidation)

	got, err := checker.Validate(context.Background(), "", &struct {
		Unknown string `validate:"nosuchtag"`
	}{})
	assert.Empty(t, got)
	require.ErrorIs(t, err, validate.ErrValidation)
}

func ptr[T any](value T) *T { return &value }
