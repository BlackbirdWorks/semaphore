package bootstrap_test

import (
	jsonv2 "encoding/json/v2"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/validate"
)

// taggedRoots are the structs that the validator checks by their tags. Every struct below them is walked.
func taggedRoots() []reflect.Type {
	return []reflect.Type{
		reflect.TypeFor[bootstrap.Config](),
		reflect.TypeFor[bootstrap.S3Connection](),
		reflect.TypeFor[bootstrap.KinesisConnection](),
		reflect.TypeFor[bootstrap.SQSConnection](),
		reflect.TypeFor[bootstrap.RedshiftConnection](),
		reflect.TypeFor[bootstrap.DynamoDBConnection](),
		reflect.TypeFor[bootstrap.FileConnection](),
		reflect.TypeFor[bootstrap.HTTPConnection](),
		reflect.TypeFor[bootstrap.GitHubConnection](),
		reflect.TypeFor[bootstrap.GitLabConnection](),
		reflect.TypeFor[bootstrap.BitbucketConnection](),
		reflect.TypeFor[bootstrap.PostgreSQLConnection](),
		reflect.TypeFor[bootstrap.MongoDBConnection](),
		reflect.TypeFor[bootstrap.GoogleStorageConnection](),
		reflect.TypeFor[bootstrap.AzureBlobStorageConnection](),
		reflect.TypeFor[bootstrap.KubernetesConfigMapConnection](),
		reflect.TypeFor[bootstrap.RedisConnection](),
		reflect.TypeFor[bootstrap.ValkeyConnection](),
	}
}

// unmarkedFields are the fields without a rule whose tag line has no room for the mark (the line would pass the 120
// characters of the linter). Each is a setting that no tag states: a file mode, a polling bound, a flag.
func unmarkedFields() []string {
	return []string{
		"Server.UnixSocketMode", "Evaluation.DisableSemaphoreMetadata", "FlagSets.Jitter", "FlagSets.MaxObjects",
		"KafkaMetadata.AllowAutoTopicCreation",
	}
}

// holdsStructs reports whether a field is a slice, an array or a map (behind pointers) of structs: the library goes
// into the elements only for the tag dive, so such a field needs a tag (dive, or - for a check by hand).
func holdsStructs(typ reflect.Type) bool {
	for typ.Kind() == reflect.Pointer {
		typ = typ.Elem()
	}

	if typ.Kind() != reflect.Slice && typ.Kind() != reflect.Array && typ.Kind() != reflect.Map {
		return false
	}

	_, isStruct := elemStruct(typ)

	return isStruct
}

func elemStruct(typ reflect.Type) (reflect.Type, bool) {
	for typ.Kind() == reflect.Pointer || typ.Kind() == reflect.Slice || typ.Kind() == reflect.Array ||
		typ.Kind() == reflect.Map {
		typ = typ.Elem()
	}

	return typ, typ.Kind() == reflect.Struct && typ != reflect.TypeFor[time.Time]()
}

// needsMark reports whether a field without a tag needs one: a list or a map of structs always (the library does not
// go into it without dive), any other field unless it is a struct that is walked itself or one of the unmarked ones.
func needsMark(name string, typ reflect.Type, isStruct bool) bool {
	return holdsStructs(typ) || !isStruct && !slices.Contains(unmarkedFields(), name)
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
		_, tagged := field.Tag.Lookup(validate.TagName)

		// a type of another package (the lru settings of flagspec) carries no tags: its own rules check it, and the
		// field that holds it is marked
		if isStruct && child.PkgPath() == typ.PkgPath() {
			missing = append(missing, untagged(child, seen)...)
		}

		if !inline && !tagged && needsMark(typ.Name()+"."+field.Name, field.Type, isStruct) {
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
		Hidden string            `yaml:"-"`
		Items  []forgottenStruct `validate:"dive" yaml:"items"`
	}
	// the library goes into a list or a map of structs only for the tag dive.
	noDiveStruct struct {
		List    []markedStruct           `yaml:"list"`
		Map     map[string]markedStruct  `yaml:"map"`
		Pointer *[]markedStruct          `yaml:"pointer"`
		Array   [2]markedStruct          `yaml:"array"`
		Marked  []markedStruct           `validate:"-"    yaml:"marked"`
		Dived   map[string]*markedStruct `validate:"dive" yaml:"dived"`
		Strings []string                 `validate:"-"    yaml:"strings"`
	}
)

// A field with a key but no rule, and no mark that it has none, fails the walk: a new field cannot skip validation
// silently.
func TestValidateTags_EveryFieldHasARule(t *testing.T) {
	t.Parallel()

	type row struct {
		root        reflect.Type
		name        string
		wantMissing []string
	}

	tests := make([]row, 0, 3+len(taggedRoots()))
	tests = append(tests, []row{
		{name: "a rule and a mark", root: reflect.TypeFor[markedStruct]()},
		{
			name: "a field with neither", root: reflect.TypeFor[forgottenStruct](),
			wantMissing: []string{"forgottenStruct.Name"},
		},
		{
			name: "a nested struct is walked, a hidden field is not", root: reflect.TypeFor[nestedStruct](),
			wantMissing: []string{"forgottenStruct.Name"},
		},
		{
			name: "a list or a map of structs without dive or a mark",
			root: reflect.TypeFor[noDiveStruct](),
			wantMissing: []string{
				"noDiveStruct.List",
				"noDiveStruct.Map",
				"noDiveStruct.Pointer",
				"noDiveStruct.Array",
			},
		},
	}...)

	for _, root := range taggedRoots() {
		tests = append(tests, row{name: "the bootstrap type " + root.Name(), root: root})
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.wantMissing, untagged(tt.root, map[reflect.Type]bool{}))
		})
	}
}

type schemaProperty struct {
	Type    any      `json:"type"`
	Minimum *float64 `json:"minimum"`
	Maximum *float64 `json:"maximum"`
	Enum    []any    `json:"enum"`
}

type schemaDefs map[string]struct {
	Properties map[string]schemaProperty `json:"properties"`
}

// schemaGaps lists the rules of typ and the structs below it (min and max of a number, oneof of a string) that the
// schema does not say: the property has another bound, or lacks a value of the enumeration.
func schemaGaps(defs schemaDefs, typ reflect.Type, seen map[reflect.Type]bool) []string {
	if seen[typ] {
		return nil
	}

	seen[typ] = true

	var gaps []string

	for field := range typ.Fields() {
		if child, isStruct := elemStruct(field.Type); isStruct {
			gaps = append(gaps, schemaGaps(defs, child, seen)...)
		}

		gaps = append(gaps, fieldGaps(defs, typ.Name(), &field)...)
	}

	return gaps
}

// The generated JSON schema says the bounds and the values that the rule tags of the converted structs say, so that
// the schema cannot drift from what the loader refuses.
func TestValidateTags_SchemaAgrees(t *testing.T) {
	t.Parallel()

	raw, err := bootstrap.JSONSchema()
	require.NoError(t, err)

	var doc struct {
		Defs schemaDefs `json:"$defs"`
	}

	require.NoError(t, jsonv2.Unmarshal(raw, &doc, jsonkit.Lenient()))

	for _, root := range taggedRoots() {
		t.Run(root.Name(), func(t *testing.T) {
			t.Parallel()

			assert.Empty(t, schemaGaps(doc.Defs, root, map[reflect.Type]bool{}))
		})
	}

	t.Run("a drift is seen", func(t *testing.T) {
		t.Parallel()

		type drift struct {
			Count *int   `json:"count" validate:"omitempty,min=1,max=9"`
			Mode  string `json:"mode"  validate:"oneof=a c"`
		}

		defs := schemaDefs{"drift": {Properties: map[string]schemaProperty{
			"count": {Minimum: new(2.0)},
			"mode":  {Enum: []any{"a", "b"}},
		}}}

		assert.Equal(t, []string{"drift.Count min 1", "drift.Count max 9", "drift.Mode oneof c"},
			schemaGaps(defs, reflect.TypeFor[drift](), map[reflect.Type]bool{}))
	})
}

// isIntKind reports whether a type is a plain integer: a named type such as a duration is checked by its own bounds.
func isIntKind(typ reflect.Type) bool {
	return typ == reflect.TypeFor[int]() || typ == reflect.TypeFor[int32]() || typ == reflect.TypeFor[int64]()
}

// fieldGaps lists the rules of one field that the schema property of the same name does not say.
func fieldGaps(defs schemaDefs, typeName string, field *reflect.StructField) []string {
	name, _, _ := strings.Cut(field.Tag.Get("json"), ",")
	prop := defs[typeName].Properties[name]
	where := typeName + "." + field.Name
	number := isIntKind(field.Type) || field.Type.Kind() == reflect.Pointer && isIntKind(field.Type.Elem())

	var gaps []string

	for rule := range strings.SplitSeq(field.Tag.Get(validate.TagName), ",") {
		key, value, _ := strings.Cut(rule, "=")

		switch {
		case (key == "min" || key == ruleMax) && number && !hasBound(prop, key, value):
			gaps = append(gaps, where+" "+key+" "+value)
		case key == "oneof":
			for option := range strings.FieldsSeq(value) {
				if !slices.Contains(prop.Enum, any(option)) {
					gaps = append(gaps, where+" oneof "+option)
				}
			}
		}
	}

	return gaps
}

// hasBound reports whether the property has the bound (min or max) of the rule.
func hasBound(prop schemaProperty, key, value string) bool {
	bound, err := strconv.ParseFloat(value, 64)
	if err != nil {
		return false
	}

	have := prop.Minimum
	if key == ruleMax {
		have = prop.Maximum
	}

	return have != nil && *have == bound
}

// A bound (minimum, maximum) is a keyword of a number: on a string, as a duration or a size is in the schema, it does
// nothing, and the page of the reference would promise a limit that the schema does not have.
func TestValidateTags_SchemaBoundsAreOnNumbers(t *testing.T) {
	t.Parallel()

	raw, err := bootstrap.JSONSchema()
	require.NoError(t, err)

	var doc struct {
		Defs schemaDefs `json:"$defs"`
	}

	require.NoError(t, jsonv2.Unmarshal(raw, &doc, jsonkit.Lenient()))

	var misplaced []string

	for name, def := range doc.Defs {
		for key, prop := range def.Properties {
			if (prop.Minimum != nil || prop.Maximum != nil) && prop.Type != "integer" && prop.Type != "number" {
				misplaced = append(misplaced, name+"."+key)
			}
		}
	}

	assert.Empty(t, misplaced)
}
