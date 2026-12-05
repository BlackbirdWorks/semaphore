package bootstrap_test

import (
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
)

// taggedRoots are the structs that the validator checks by their tags. Every struct below them is walked.
func taggedRoots() []reflect.Type {
	return []reflect.Type{
		reflect.TypeFor[bootstrap.RedisConnection](),
		reflect.TypeFor[bootstrap.ValkeyConnection](),
		reflect.TypeFor[bootstrap.Segments](),
	}
}

func elemStruct(typ reflect.Type) (reflect.Type, bool) {
	for typ.Kind() == reflect.Pointer || typ.Kind() == reflect.Slice || typ.Kind() == reflect.Map {
		typ = typ.Elem()
	}

	return typ, typ.Kind() == reflect.Struct && typ != reflect.TypeFor[time.Time]()
}

// untagged lists the fields (Type.Field) of typ and of the structs below it that have a yaml key and neither a
// validate tag nor a struct type that is walked itself. "-" is the explicit mark of a field without a rule.
func untagged(typ reflect.Type, seen map[reflect.Type]bool) []string {
	if seen[typ] {
		return nil
	}

	seen[typ] = true

	var missing []string

	for field := range typ.Fields() {
		if !field.IsExported() {
			continue
		}

		key, options, _ := strings.Cut(field.Tag.Get("yaml"), ",")
		if key == "-" {
			continue
		}

		inline := strings.Contains(options, "inline")
		child, isStruct := elemStruct(field.Type)
		_, tagged := field.Tag.Lookup("validate")

		if isStruct {
			missing = append(missing, untagged(child, seen)...)
		}

		if !inline && !tagged && !isStruct {
			missing = append(missing, typ.Name()+"."+field.Name)
		}
	}

	return missing
}

type (
	markedStruct struct {
		Name  string `validate:"required" yaml:"name"`
		Other string `validate:"-"        yaml:"other"`
	}
	forgottenStruct struct {
		Name string `yaml:"name"`
	}
	nestedStruct struct {
		Inner  forgottenStruct   `yaml:"inner"`
		Items  []forgottenStruct `validate:"dive" yaml:"items"`
		Hidden string            `yaml:"-"`
	}
)

// A field with a key but no rule, and no mark that it has none, fails the walk: a new field cannot skip validation
// silently.
func TestValidateTags_EveryFieldHasARule(t *testing.T) {
	t.Parallel()

	tests := []struct {
		root        reflect.Type
		name        string
		wantMissing []string
	}{
		{name: "a rule and a mark", root: reflect.TypeFor[markedStruct]()},
		{
			name: "a field with neither", root: reflect.TypeFor[forgottenStruct](),
			wantMissing: []string{"forgottenStruct.Name"},
		},
		{
			name: "a nested struct is walked, a hidden field is not", root: reflect.TypeFor[nestedStruct](),
			wantMissing: []string{"forgottenStruct.Name"},
		},
	}

	for _, root := range taggedRoots() {
		tests = append(tests, struct {
			root        reflect.Type
			name        string
			wantMissing []string
		}{name: "the bootstrap type " + root.Name(), root: root})
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.wantMissing, untagged(tt.root, map[reflect.Type]bool{}))
		})
	}
}

// rules reads a tag as the list of its rules, with the parameter: "omitempty,min=1" is {omitempty, min=1}.
func rules(field reflect.StructField) []string {
	return strings.Split(field.Tag.Get("validate"), ",")
}

// schemaMismatches lists the fields of typ and below where the validate tag and the jsonschema tag, which the
// generated schema is made of, say different bounds or values: a minimum of the schema is a min of the tag, the enum of
// the schema is the oneof of the tag, and the other way round for numbers and enums.
func schemaMismatches(typ reflect.Type, seen map[reflect.Type]bool) []string {
	if seen[typ] {
		return nil
	}

	seen[typ] = true

	var mismatches []string

	for field := range typ.Fields() {
		if child, isStruct := elemStruct(field.Type); isStruct {
			mismatches = append(mismatches, schemaMismatches(child, seen)...)
		}

		name := typ.Name() + "." + field.Name
		schemaMin, schemaEnum := schemaOf(field)
		tagMin, tagEnum, number := tagOf(field)

		if schemaMin != tagMin && (number || schemaMin != "") {
			mismatches = append(mismatches, name+" minimum "+strconv.Quote(schemaMin)+" against min "+strconv.Quote(tagMin))
		}

		if !slices.Equal(schemaEnum, tagEnum) && field.Name != "Type" {
			mismatches = append(mismatches, name+" enum "+strings.Join(schemaEnum, "|")+" against oneof "+strings.Join(tagEnum, "|"))
		}
	}

	return mismatches
}

func schemaOf(field reflect.StructField) (minimum string, enum []string) {
	for part := range strings.SplitSeq(field.Tag.Get("jsonschema"), ",") {
		switch key, value, _ := strings.Cut(part, "="); key {
		case "minimum":
			minimum = value
		case "enum":
			enum = append(enum, value)
		}
	}

	return minimum, enum
}

// tagOf reads the min and the oneof of a validate tag. number is true for a plain number, whose bound the schema can
// say; a duration or a string length is no number of the schema.
func tagOf(field reflect.StructField) (minimum string, enum []string, number bool) {
	kind := field.Type
	for kind.Kind() == reflect.Pointer {
		kind = kind.Elem()
	}

	number = kind.Kind() == reflect.Int && kind != reflect.TypeFor[bootstrap.Duration]()

	for _, rule := range rules(field) {
		switch key, value, _ := strings.Cut(rule, "="); key {
		case "min":
			if number {
				minimum = value
			}
		case "oneof":
			enum = strings.Fields(value)
		}
	}

	return minimum, enum, number
}

// The generated JSON schema and the validate tags state the same bounds and values for the converted structs, so the
// schema cannot drift from what the loader refuses.
func TestValidateTags_SchemaAgrees(t *testing.T) {
	t.Parallel()

	for _, root := range taggedRoots() {
		t.Run(root.Name(), func(t *testing.T) {
			t.Parallel()

			assert.Empty(t, schemaMismatches(root, map[reflect.Type]bool{}))
		})
	}

	t.Run("a drift is seen", func(t *testing.T) {
		t.Parallel()

		type drift struct {
			Count *int   `jsonschema:"minimum=2" validate:"omitempty,min=1" yaml:"count"`
			Mode  string `jsonschema:"enum=a,enum=b" validate:"oneof=a c" yaml:"mode"`
		}

		assert.Len(t, schemaMismatches(reflect.TypeFor[drift](), map[reflect.Type]bool{}), 2)
	})
}
