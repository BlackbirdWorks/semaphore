package validate

import (
	"cmp"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/go-playground/validator/v10"
)

// TagName is the key of the struct tag that holds the rules: `validate:"required,min=1"`, the key the library reads
// by default. The custom names this package registers are listed for the linter in `.golangci.yml` (revive struct-tag);
// a test keeps the two lists equal.
const TagName = "validate"

// ErrValidation is the class of the errors of this package that are not a violation: a value that cannot be
// validated at all (not a struct), or a rule that cannot be registered.
var ErrValidation = errors.New("validation setup failed")

// Violation is one broken rule.
type Violation struct {
	// Path is the path of the key, such as "connections.main.sentinel.addresses[1]". Empty is the validated value
	// itself (the prefix of the call).
	Path string
	// Tag is the rule that failed: a tag of the library (required, min, oneof) or a registered one.
	Tag string
	// Param is the parameter of the rule (the 1 of min=1), possibly empty.
	Param string
	// Detail says what is expected, in words, made from the Tag and the Param. It never holds a value of the input.
	Detail string
}

// Validator checks structs. It is safe for concurrent use once its rules are registered.
type Validator struct {
	engine   *validator.Validate
	messages map[string]string
	// setup holds what went wrong while rules were registered; [Validator.Validate] returns it, so that building a
	// validator has no error to check at every call.
	setup []error
}

// New returns a Validator with the tags of the library and the rules of the package that [Tags] lists: filled,
// hostport, endpoint, nospace, noblank and printable.
func New() *Validator {
	engine := validator.New(validator.WithRequiredStructEnabled())
	engine.RegisterTagNameFunc(func(field reflect.StructField) string {
		name, _ := keyOf(&field)

		return name
	})

	checker := &Validator{engine: engine, messages: baseMessages()}

	for _, rule := range builtinRules() {
		if rule.parts != "" {
			checker.Alias(rule.name, rule.parts)

			continue
		}

		checker.Tag(rule.name, rule.message, rule.check)
	}

	return checker
}

// Tag registers the rule name. check reports whether the field is valid for the parameter of the tag (the 1s:1m of
// between=1s:1m, empty when there is none). message says what is expected and may use {param} for the parameter. A tag
// on a pointer sees the value it points to. A failure to register is returned by the next [Validator.Validate].
func (v *Validator) Tag(name, message string, check func(field reflect.Value, param string) bool) {
	err := v.engine.RegisterValidation(name, func(level validator.FieldLevel) bool {
		return check(level.Field(), level.Param())
	})
	if err != nil {
		v.setup = append(v.setup, fmt.Errorf("%w: tag %q: %w", ErrValidation, name, err))

		return
	}

	v.messages[name] = message
}

// Alias registers name as a short form of a list of rules, for a list too long for a struct tag line:
// Alias("overflow", "oneof=a b c"). A violation names the rule inside the alias (oneof), never the alias, so that its
// text and its parameter are the ones of that rule.
func (v *Validator) Alias(name, rules string) {
	v.engine.RegisterAlias(name, rules)
}

// Message sets the text of a rule that a struct-level function reports (see [Struct]); {param} stands for the
// parameter of the report.
func (v *Validator) Message(tag, message string) {
	v.messages[tag] = message
}

// Type registers a conversion: the rules of a field of one of the sample types see the converted value. It lets a
// named type be checked as the type it stands for, for example a duration type with min=1s.
func (v *Validator) Type(convert func(reflect.Value) any, samples ...any) {
	v.engine.RegisterCustomTypeFunc(func(field reflect.Value) any { return convert(field) }, samples...)
}

// Report records that the rule tag failed at the key field of the struct under check. A field may be a path below
// the struct, such as "flagFiles[1].key".
type Report func(field, tag, param string)

// Struct registers a rule that runs on every value of type T, for a rule that tags cannot say (two fields that
// exclude each other, a duplicate in a list). check calls report for each problem it finds. Register the message of
// each reported tag with [Validator.Message].
func Struct[T any](v *Validator, check func(value *T, report Report)) {
	var sample T

	v.engine.RegisterStructValidation(func(level validator.StructLevel) {
		value, ok := reflect.TypeAssert[T](level.Current())
		if !ok {
			return
		}

		check(&value, func(field, tag, param string) {
			level.ReportError(nil, field, field, tag, param)
		})
	}, sample)
}

// Validate checks value (a struct or a pointer to one) and returns every violation, sorted by path (the violations of
// one path stay in the order the library finds them): the order does not depend on the order of a map, so that a file
// gives the same errors in the same order every time. prefix is put in front of every path: the path of the value in
// the document.
func (v *Validator) Validate(prefix string, value any) ([]Violation, error) {
	if len(v.setup) > 0 {
		return nil, errors.Join(v.setup...)
	}

	list, err := v.run(value)
	if err != nil {
		return nil, err
	}

	root := reflect.ValueOf(value)
	out := make([]Violation, 0, len(list))

	for _, item := range list {
		path, fieldRules := relativePath(root, item.Namespace())

		out = append(out, Violation{
			Path:   join(prefix, path),
			Tag:    item.ActualTag(),
			Param:  item.Param(),
			Detail: v.detail(item.ActualTag(), item.Param(), item.Type(), fieldRules),
		})
	}

	slices.SortStableFunc(out, func(a, b Violation) int { return comparePaths(a.Path, b.Path) })

	return out, nil
}

// run checks value and returns the problems it found. The library panics for a tag that nobody registered, a mistake of
// the code: that is an error here, like any other failure that is no problem of the value.
func (v *Validator) run(value any) (validator.ValidationErrors, error) {
	var (
		found  validator.ValidationErrors
		failed error
	)

	func() {
		defer func() {
			if recovered := recover(); recovered != nil {
				failed = fmt.Errorf("%w: %v", ErrValidation, recovered)
			}
		}()

		err := v.engine.Struct(value)
		if err != nil && !errors.As(err, &found) {
			failed = fmt.Errorf("%w: %w", ErrValidation, err)
		}
	}()

	return found, failed
}

// detail makes the text of a rule from its tag and parameter. fieldRules is the whole tag of the field: a field with
// a min and a max says both ends of the range, whichever of the two failed.
func (v *Validator) detail(tag, param string, kind reflect.Type, fieldRules string) string {
	if tag == keyMin || tag == keyMax {
		low, high := bound(fieldRules, keyMin), bound(fieldRules, keyMax)
		if low != "" && high != "" {
			if kind == reflect.TypeFor[time.Duration]() {
				return "expected a duration from " + low + " to " + high
			}

			return "expected an integer from " + low + " to " + high
		}
	}

	if kind == reflect.TypeFor[time.Duration]() {
		switch tag {
		case keyMin:
			return "expected a duration of at least " + param
		case keyMax:
			return "expected a duration of at most " + param
		}
	}

	text, ok := v.messages[tag+"="+param]
	if !ok {
		text, ok = v.messages[tag]
	}

	if !ok {
		return "rule " + tag
	}

	if tag == "oneof" {
		param = orList(strings.Fields(param))
	}

	return strings.ReplaceAll(text, "{param}", param)
}

// orList writes values as "a, b or c" ("a or b" for two).
func orList(values []string) string {
	const separator = ", "

	list := strings.Join(values, separator)

	if head, last, found := strings.CutLast(list, separator); found {
		return head + " or " + last
	}

	return list
}

// bound returns the parameter of the min or max rule in a tag, or "".
func bound(fieldRules, key string) string {
	for rule := range strings.SplitSeq(fieldRules, ",") {
		if name, value, found := strings.Cut(rule, "="); found && name == key {
			return value
		}
	}

	return ""
}

// join puts a relative path behind a prefix.
func join(prefix, rel string) string {
	switch {
	case prefix == "":
		return strings.TrimPrefix(rel, ".")
	case rel == "":
		return prefix
	case strings.HasPrefix(rel, "["):
		return prefix + rel
	}

	return prefix + "." + strings.TrimPrefix(rel, ".")
}

// comparePaths orders two paths by their text, except that an index in brackets counts as a number: addresses[2]
// comes before addresses[12].
func comparePaths(left, right string) int {
	for lpos, rpos := 0, 0; lpos < len(left) && rpos < len(right); {
		if lpos > 0 && rpos > 0 && left[lpos-1] == '[' && right[rpos-1] == '[' && isDigit(left[lpos]) &&
			isDigit(right[rpos]) {
			endLeft, endRight := digitsEnd(left, lpos), digitsEnd(right, rpos)
			numLeft, numRight := strings.TrimLeft(left[lpos:endLeft], "0"), strings.TrimLeft(right[rpos:endRight], "0")

			// a longer run of digits (without the zeros before them) is a bigger number
			if order := cmp.Or(cmp.Compare(len(numLeft), len(numRight)), cmp.Compare(numLeft, numRight)); order != 0 {
				return order
			}

			lpos, rpos = endLeft, endRight

			continue
		}

		if left[lpos] != right[rpos] {
			return cmp.Compare(left[lpos], right[rpos])
		}

		lpos++
		rpos++
	}

	return cmp.Compare(len(left), len(right))
}

func isDigit(c byte) bool { return c >= '0' && c <= '9' }

// digitsEnd is the index after the run of digits that starts at from.
func digitsEnd(text string, from int) int {
	for from < len(text) && isDigit(text[from]) {
		from++
	}

	return from
}
