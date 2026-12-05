package bootstrap

import (
	"reflect"
	"strings"

	"github.com/invopop/jsonschema"

	"github.com/blackbirdworks/semaphore/pkgs/validate"
)

// ruleRoots are the structs whose rule tags are the source of the bounds and the enumerations of the schema: the
// loader refuses what the tag refuses and the schema says what the tag says. The structs below them are walked too.
func ruleRoots() []reflect.Type {
	return []reflect.Type{
		reflect.TypeFor[RedisConnection](),
		reflect.TypeFor[ValkeyConnection](),
		reflect.TypeFor[Segments](),
		reflect.TypeFor[Observability](),
		reflect.TypeFor[Exporter](),
		reflect.TypeFor[KafkaSettings](),
		reflect.TypeFor[Retry](),
		reflect.TypeFor[TLS](),
		reflect.TypeFor[Credentials](),
		reflect.TypeFor[S3Connection](),
		reflect.TypeFor[HTTPConnection](),
		reflect.TypeFor[HTTPTimeouts](),
		reflect.TypeFor[KubernetesConfigMapConnection](),
		reflect.TypeFor[GoogleStorageConnection](),
		reflect.TypeFor[AzureBlobStorageConnection](),
	}
}

// applyRules sets the minimum, the maximum and the enumeration of the properties of the structs of [ruleRoots] from
// their rule tags (min, max and oneof of a number or a string). A duration is a string in the schema and has no bound
// there.
func applyRules(root *jsonschema.Schema) {
	seen := map[reflect.Type]bool{}

	for _, typ := range ruleRoots() {
		applyRulesOf(root, typ, seen)
	}

	switchSegmentsLRU(root)

	// the tag stays short: the default of the lowest TLS version is set here
	for _, name := range []string{"HTTPTLS", "TLS"} {
		if prop, ok := root.Definitions[name].Properties.Get("minVersion"); ok {
			prop.Default = TLSVersion12
		}
	}
}

func applyRulesOf(root *jsonschema.Schema, typ reflect.Type, seen map[reflect.Type]bool) {
	if seen[typ] {
		return
	}

	seen[typ] = true

	def := root.Definitions[typ.Name()]

	for field := range typ.Fields() {
		child := field.Type
		for child.Kind() == reflect.Pointer || child.Kind() == reflect.Slice || child.Kind() == reflect.Map {
			child = child.Elem()
		}

		if child.Kind() == reflect.Struct {
			applyRulesOf(root, child, seen)
		}

		name, _, _ := strings.Cut(field.Tag.Get("json"), ",")

		var prop *jsonschema.Schema
		if def != nil && def.Properties != nil { // a type with its own schema (SegmentsLRU) has no properties here
			prop, _ = def.Properties.Get(name)
		}

		if prop != nil {
			applyFieldRules(prop, child, field.Tag.Get(validate.TagName))
		}
	}
}

// applyFieldRules sets the keywords that the rules of one field say.
func applyFieldRules(prop *jsonschema.Schema, kind reflect.Type, rules string) {
	isNumber := kind.Kind() >= reflect.Int && kind.Kind() <= reflect.Int64 && kind != reflect.TypeFor[Duration]()

	for rule := range strings.SplitSeq(rules, ",") {
		key, value, _ := strings.Cut(rule, "=")

		switch {
		case key == "min" && isNumber:
			setText(&prop.Minimum, value)
		case key == "max" && isNumber:
			setText(&prop.Maximum, value)
		case key == "oneof" && kind.Kind() == reflect.String:
			prop.Enum = prop.Enum[:0]

			for option := range strings.FieldsSeq(value) {
				prop.Enum = append(prop.Enum, option)
			}
		}
	}
}

// setText sets a value of a string type, the json.Number of the schema, without naming it.
func setText[T ~string](dst *T, value string) {
	*dst = T(value)
}

// switchSegmentsLRU lets segments.lru also be off, on or a boolean: the mapping of the settings is one of the forms.
func switchSegmentsLRU(root *jsonschema.Schema) {
	if prop, found := root.Definitions["Segments"].Properties.Get("lru"); found {
		*prop = jsonschema.Schema{
			Description: prop.Description,
			OneOf: []*jsonschema.Schema{
				{Type: jsonString, Enum: []any{lruOff, lruOn}},
				{Type: "boolean"},
				{Ref: "#/$defs/SegmentsLRU"},
			},
		}
	}
}
