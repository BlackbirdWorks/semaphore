package flagspec

import (
	"reflect"

	"github.com/blackbirdworks/semaphore/pkgs/validate"
)

// The tags that a rule of this package reports (the other names are the tags of the library).
const (
	tagName     = "name"
	tagChecksum = "checksum"
	tagKind     = "kind"
	tagFormat   = "format"
)

// rules builds the validator of the documents: the rules of the structs below carry validate tags, and the checks
// that tags cannot say are struct-level functions.
func rules() *validate.Validator {
	checker := validate.New()

	checker.Tag(tagName, "does not match ^[a-z][a-z0-9-]{0,62}$", func(field reflect.Value, _ string) bool {
		return validName(field.String())
	})

	checker.Message("required", "is required")
	checker.Message("filled", "is required")
	checker.Message("gte", "must not be negative")
	checker.Message("lte", "is not supported")
	checker.Message("min", "must be at least {param}")
	checker.Message("oneof", "must be {param}")
	checker.Message(tagKind, "is not flags, flagSets or segments")
	checker.Message(tagFormat, "is not {param}")
	checker.Message(tagChecksum, "{param}")

	validate.Struct(checker, objectRule)

	return checker
}

// objectRule: the format depends on the kind, and the checksum has a form of its own.
func objectRule(obj *Object, report validate.Report) {
	switch obj.Kind {
	case KindFlags:
		if obj.Format != FormatYAML && obj.Format != FormatJSON && obj.Format != FormatTOML {
			report("format", tagFormat, "yaml, json or toml")
		}
	case KindFlagSets, KindSegments:
		if obj.Format != FormatYAML && obj.Format != FormatJSON {
			report("format", tagFormat, "yaml or json")
		}
	default:
		report("kind", tagKind, "")
	}

	err := validChecksum(obj.Checksum)
	if err != nil {
		report("checksum", tagChecksum, err.Error())
	}
}

// codeOf is the code of a problem that a rule found.
func codeOf(tag string) Code {
	switch tag {
	case "required", "filled":
		return CodeMissingValue
	case tagName:
		return CodeInvalidName
	case "lte":
		return CodeUnsupportedVersion
	case tagChecksum:
		return CodeInvalidChecksum
	}

	return CodeInvalidValue
}

// addViolations records what the rules found for value, whose path is path, as problems of owner.
func addViolations(probs *problems, owner entry, checker *validate.Validator, path string, value any) {
	violations, err := checker.Validate(path, value)
	if err != nil {
		probs.addf(owner, CodeInvalidValue, path, "the validation rules are broken: %s", err.Error())

		return
	}

	for _, item := range violations {
		probs.addf(owner, codeOf(item.Tag), item.Path, "%s", item.Detail)
	}
}
