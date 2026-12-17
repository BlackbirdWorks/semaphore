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
	// converts are the conversions of [Validator.Type] by sample type: the library reports the converted value.
	converts map[reflect.Type]func(reflect.Value) any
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

	if v.converts == nil {
		v.converts = make(map[reflect.Type]func(reflect.Value) any)
	}

	for _, sample := range samples {
		v.converts[reflect.TypeOf(sample)] = convert
	}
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

// Validate checks value (a struct or a pointer to one) and returns every violation, sorted by path, then rule and
// parameter: the order does not depend on the order of a map, so that a file gives the same errors in the same order
// every time. prefix is put in front of every path: the path of the value in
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

	// the namespace of the library does not tell the keys of a map apart when they hold brackets: the readings of it that
	// hold the offending value are taken in turn, so that each violation gets a path of its own
	turns := make(map[string]int)
	memo := make(keyMemo)

	for _, item := range list {
		readings := relativePaths(root, item.Namespace(), item.Value(), memo, v.converted)
		picked := readings[0]

		// only a violation with several readings needs the key that counts equal ones
		if len(readings) > 1 {
			turn := fmt.Sprintf("%s\x00%s\x00%s\x00%#v", item.Namespace(), item.ActualTag(), item.Param(), item.Value())
			picked = readings[turns[turn]%len(readings)]
			turns[turn]++
		}

		out = append(out, Violation{
			Path:   join(prefix, picked.path),
			Tag:    item.ActualTag(),
			Param:  item.Param(),
			Detail: v.detail(item.ActualTag(), item.Param(), item.Type(), picked.tag),
		})
	}

	slices.SortFunc(out, func(a, b Violation) int {
		return cmp.Or(comparePaths(a.Path, b.Path), cmp.Compare(a.Tag, b.Tag), cmp.Compare(a.Param, b.Param),
			cmp.Compare(a.Detail, b.Detail))
	})

	return out, nil
}

// converted is the value of field as the library reports it: converted when a conversion is registered for its type.
func (v *Validator) converted(field reflect.Value) any {
	if convert, ok := v.converts[field.Type()]; ok {
		return convert(field)
	}

	return field.Interface()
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
		if err == nil {
			return
		}

		problems, isProblems := errors.AsType[validator.ValidationErrors](err)
		if !isProblems {
			failed = fmt.Errorf("%w: %w", ErrValidation, err)

			return
		}

		found = problems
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
// comes before addresses[12], and leading zeros do not count. It is a total order: the paths are compared as
// sequences (numbers by value, the rest by byte) and a path that ends first is the smaller; paths that are equal as
// sequences (a[01] and a[1]) are ordered by their original text.
func comparePaths(left, right string) int {
	normLeft, normRight := withoutLeadingZeros(left), withoutLeadingZeros(right)

	lpos, rpos := 0, 0
	for lpos < len(normLeft) && rpos < len(normRight) {
		if lpos > 0 && rpos > 0 && normLeft[lpos-1] == '[' && normRight[rpos-1] == '[' && isDigit(normLeft[lpos]) &&
			isDigit(normRight[rpos]) {
			endLeft, endRight := digitsEnd(normLeft, lpos), digitsEnd(normRight, rpos)
			numLeft, numRight := normLeft[lpos:endLeft], normRight[rpos:endRight]

			// a longer run of digits is a bigger number: the zeros before them are gone
			if order := cmp.Or(cmp.Compare(len(numLeft), len(numRight)), cmp.Compare(numLeft, numRight)); order != 0 {
				return order
			}

			lpos, rpos = endLeft, endRight

			continue
		}

		if normLeft[lpos] != normRight[rpos] {
			return cmp.Compare(normLeft[lpos], normRight[rpos])
		}

		lpos++
		rpos++
	}

	// the one that ended first is the smaller; when both end together the original text decides
	return cmp.Or(
		cmp.Compare(boolInt(lpos < len(normLeft)), boolInt(rpos < len(normRight))),
		cmp.Compare(left, right),
	)
}

func boolInt(value bool) int {
	if value {
		return 1
	}

	return 0
}

// withoutLeadingZeros removes the zeros in front of the digits of an index in brackets ("[007]" becomes "[7]", "[000]"
// becomes "[0]").
func withoutLeadingZeros(path string) string {
	var out strings.Builder

	for pos := 0; pos < len(path); {
		_ = out.WriteByte(path[pos])
		pos++

		if path[pos-1] != '[' || pos >= len(path) || !isDigit(path[pos]) {
			continue
		}

		end := digitsEnd(path, pos)

		digits := strings.TrimLeft(path[pos:end], "0")
		if digits == "" {
			digits = "0"
		}

		_, _ = out.WriteString(digits)

		pos = end
	}

	return out.String()
}

func isDigit(c byte) bool { return c >= '0' && c <= '9' }

// digitsEnd is the index after the run of digits that starts at from.
func digitsEnd(text string, from int) int {
	for from < len(text) && isDigit(text[from]) {
		from++
	}

	return from
}
