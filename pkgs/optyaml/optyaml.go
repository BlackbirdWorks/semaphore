// Package optyaml sets the fields of a client library options struct from a YAML mapping, strictly and typed: the one
// helper behind the `client` section of a connection. The keys are the field names of the struct, written as the
// library spells them (MaxFlushDelay) or in lowerCamel form (maxFlushDelay).
//
// The decoder knows nothing of any library: it reads the struct by reflection. An unknown key, a wrong type, a value
// out of range, a field that YAML cannot carry (a func, an interface, a channel, TLS material, a time) and a field
// that the caller lists as refused (a credential, or a setting that the connection already has a typed key for) are
// all errors that name the path of the key and never the value. Start-up configuration only: not a hot path.
package optyaml

import (
	"errors"
	"fmt"
	"maps"
	"math"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode"
)

// maxDepth bounds the nesting of structs: the option structs of the libraries are shallow.
const maxDepth = 8

// spellings is the number of names a field answers to: its Go name and its lowerCamel form.
const spellings = 2

// maxSuggestions is the number of names an unknown key is offered.
const maxSuggestions = 3

// ErrSetting is the class of every error of the package.
var ErrSetting = errors.New("invalid client setting")

// credentialName matches the names of the fields that may carry a credential.
var credentialName = regexp.MustCompile(
	`(?i)pass|secret|token|credential|username|auth|key|cert|bearer|iam|sasl|jwt|oauth|principal|cookie|` +
		`signature|hmac|session|login`,
)

// Policy classifies the fields of one options struct.
type Policy struct {
	// Refused maps the dotted Go path of a field ("Password", "Dialer.Timeout") to the text that tells what to use
	// instead. A refused field is never set from YAML, whatever its type.
	Refused map[string]string
	// ReviewedSafe lists the dotted paths of fields whose names look like a credential (see [Unclassified]) and that
	// were read and found to hold none, with the reason.
	ReviewedSafe map[string]string
	// Bounds maps the dotted Go path of a numeric field (an integer or a duration) to the range the field may take.
	// A field of a size that the library allocates up front, or that can make it panic, needs one. A number outside
	// its range is an error that names the range and never the value.
	Bounds map[string]Range
	// Root is the first element of the path in an error message. Empty means "client": a section that sits inside
	// another one names its own path ("client.http").
	Root string
}

// Range is an inclusive range of an integer field, or of a duration field in nanoseconds.
type Range struct {
	Min, Max int64
}

type decoder struct {
	policy Policy
	errs   []error
}

// leaf is a field that a YAML mapping can set.
type leaf struct {
	typ  reflect.Type
	path string
}

// root is the first element of the path of the messages.
func (p Policy) root() string {
	if p.Root == "" {
		return "client"
	}

	return p.Root
}

// Decode sets the fields of dst, a pointer to a struct, from raw, the decoded YAML mapping. Fields that raw does not
// name keep their value. Every problem is reported, in the order of the keys, each with its path ("client.Dialer.X").
func Decode(dst any, raw map[string]any, policy Policy) error {
	value := reflect.ValueOf(dst)
	if value.Kind() != reflect.Pointer || value.IsNil() || value.Elem().Kind() != reflect.Struct {
		return fmt.Errorf("%w: the target is not a pointer to a struct", ErrSetting)
	}

	// decode into a copy: dst changes only when every key is good
	scratch := reflect.New(value.Elem().Type())
	scratch.Elem().Set(value.Elem())

	dec := decoder{policy: policy}

	dec.structValue(scratch.Elem(), raw, policy.root(), "", 0)

	if len(dec.errs) > 0 {
		return errors.Join(dec.errs...)
	}

	value.Elem().Set(scratch.Elem())

	return nil
}

func (d *decoder) failf(path, format string, args ...any) {
	d.errs = append(d.errs, fmt.Errorf("%s: %w: %s", path, ErrSetting, fmt.Sprintf(format, args...)))
}

// structValue sets the fields of target from the mapping raw. path is the path in messages, goPath the dotted Go
// name that the policy knows the field by.
func (d *decoder) structValue(target reflect.Value, raw map[string]any, path, goPath string, depth int) {
	if depth > maxDepth {
		d.failf(path, "nested too deep")

		return
	}

	index := fieldIndex(target.Type())
	named := map[int]string{}

	for _, key := range sortedKeys(raw) {
		keyPath := path + "." + key

		pos, ok := index[key]
		if !ok {
			d.failf(keyPath, "unknown key; the nearest names are %s",
				strings.Join(d.nearest(key, target.Type(), goPath), ", "))

			continue
		}

		first, twice := named[pos]
		if twice {
			d.failf(keyPath, "names the same field as %q", first)

			continue
		}

		named[pos] = key

		field := target.Type().Field(pos)
		fieldPath := join(goPath, field.Name)

		if hint, refused := d.policy.Refused[fieldPath]; refused {
			d.failf(keyPath, "refused: %s", hint)

			continue
		}

		d.value(target.Field(pos), raw[key], keyPath, fieldPath, depth)
	}
}

// value sets one field from the decoded YAML value given.
func (d *decoder) value(target reflect.Value, given any, path, goPath string, depth int) {
	t := target.Type()

	if why := unsettable(t); why != "" {
		d.failf(path, "cannot be set from YAML (%s)", why)

		return
	}

	if given == nil {
		d.failf(path, "expected %s, got null", describe(t))

		return
	}

	switch {
	case t.Kind() == reflect.Pointer:
		elem := reflect.New(t.Elem())
		if !target.IsNil() {
			elem.Elem().Set(target.Elem())
		}

		d.value(elem.Elem(), given, path, goPath, depth)
		target.Set(elem)
	case t == reflect.TypeFor[time.Duration]():
		d.duration(target, given, path, goPath)
	case t.Kind() == reflect.Struct:
		mapping, ok := given.(map[string]any)
		if !ok {
			d.failf(path, "expected a mapping")

			return
		}

		d.structValue(target, mapping, path, goPath, depth+1)
	case t.Kind() == reflect.Slice:
		d.slice(target, given, path, goPath, depth)
	case t.Kind() == reflect.Map:
		d.mapValue(target, given, path, goPath, depth)
	default:
		d.scalar(target, given, path, goPath)
	}
}

func (d *decoder) duration(target reflect.Value, given any, path, goPath string) {
	text, ok := given.(string)
	if !ok {
		d.failf(path, "expected a duration written as a string such as 5s")

		return
	}

	parsed, err := time.ParseDuration(text)
	if err != nil {
		d.failf(path, "expected a duration such as 5s or 1m30s")

		return
	}

	if d.inRange(goPath, path, int64(parsed), true) {
		target.SetInt(int64(parsed))
	}
}

// inRange reports whether num is in the range that the policy gives the field, and fails when it is not. A field
// with no range is free.
func (d *decoder) inRange(goPath, path string, num int64, isDuration bool) bool {
	bound, bounded := d.policy.Bounds[goPath]
	if !bounded || (num >= bound.Min && num <= bound.Max) {
		return true
	}

	d.outOfRange(bound, path, isDuration)

	return false
}

// outOfRange records that a number is outside the range of its field; the message names the range, never the value.
func (d *decoder) outOfRange(bound Range, path string, isDuration bool) {
	if isDuration {
		d.failf(path, "expected a duration from %s to %s", time.Duration(bound.Min), time.Duration(bound.Max))
	} else {
		d.failf(path, "expected an integer from %d to %d", bound.Min, bound.Max)
	}
}

// inFloatRange checks a float against the range of its field, when it has one.
func (d *decoder) inFloatRange(goPath, path string, num float64) bool {
	bound, bounded := d.policy.Bounds[goPath]
	if !bounded || (compareFloatInt(num, bound.Min) >= 0 && compareFloatInt(num, bound.Max) <= 0) {
		return true
	}

	d.failf(path, "expected a number from %d to %d", bound.Min, bound.Max)

	return false
}

// compareFloatInt orders num against i exactly: -1, 0 or 1. Converting i to a float would round it, so a bound that a
// float cannot hold (math.MaxInt64 is 2^63 as a float) would admit a value outside the range. num is not NaN.
func compareFloatInt(num float64, i int64) int {
	const twoTo63 = float64(1 << 63)

	switch {
	case num >= twoTo63:
		return 1
	case num < -twoTo63:
		return -1
	}

	whole := math.Trunc(num)

	switch asInt := int64(whole); {
	case asInt < i:
		return -1
	case asInt > i:
		return 1
	}

	switch frac := num - whole; {
	case frac < 0:
		return -1
	case frac > 0:
		return 1
	}

	return 0
}

func (d *decoder) slice(target reflect.Value, given any, path, goPath string, depth int) {
	items, ok := given.([]any)
	if !ok {
		d.failf(path, "expected a list")

		return
	}

	out := reflect.MakeSlice(target.Type(), len(items), len(items))

	for i, item := range items {
		d.value(out.Index(i), item, fmt.Sprintf("%s[%d]", path, i), goPath, depth)
	}

	target.Set(out)
}

func (d *decoder) mapValue(target reflect.Value, given any, path, goPath string, depth int) {
	mapping, ok := given.(map[string]any)
	if !ok || target.Type().Key().Kind() != reflect.String {
		d.failf(path, "expected a mapping with string keys")

		return
	}

	out := reflect.MakeMapWithSize(target.Type(), len(mapping))

	for _, key := range sortedKeys(mapping) {
		elem := reflect.New(target.Type().Elem()).Elem()
		d.value(elem, mapping[key], path+"."+key, goPath, depth)
		out.SetMapIndex(reflect.ValueOf(key).Convert(target.Type().Key()), elem)
	}

	target.Set(out)
}

// scalar sets a boolean, a number or a string. No coercion: 1 is no boolean and 3 is no string.
func (d *decoder) scalar(target reflect.Value, given any, path, goPath string) {
	t := target.Type()

	switch {
	case t.Kind() == reflect.Bool:
		if b, ok := given.(bool); ok {
			target.SetBool(b)

			return
		}
	case t.Kind() == reflect.String:
		if s, ok := given.(string); ok {
			target.SetString(s)

			return
		}
	case isInt(t.Kind()):
		d.integer(target, given, path, goPath)

		return
	case isUint(t.Kind()):
		d.unsigned(target, given, path, goPath)

		return
	case t.Kind() == reflect.Float32 || t.Kind() == reflect.Float64:
		if d.float(target, given, path, goPath) {
			return
		}
	}

	d.failf(path, "expected %s", describe(t))
}

// float sets a float field; it tells whether the value was a number that fits the field (a number outside its range
// is an error already recorded).
func (d *decoder) float(target reflect.Value, given any, path, goPath string) bool {
	num, ok := asFloat(given)
	if !ok || math.IsInf(num, 0) || math.IsNaN(num) || target.OverflowFloat(num) {
		return false
	}

	// the field stores the rounded value, and that is the one that the range must hold
	stored := num
	if target.Kind() == reflect.Float32 {
		stored = float64(float32(num))
	}

	// an integer is held to the range as the integer that it is: as a float it may round into the range
	if d.integerInRange(goPath, path, given) && d.inFloatRange(goPath, path, num) &&
		d.inFloatRange(goPath, path, stored) {
		target.SetFloat(num)
	}

	return true
}

// integerInRange checks an integer input against the range of its float field in integer space, before it is rounded to
// a float: 2^53+1 is above a maximum of 2^53 although it rounds to 2^53. A float input, and a field with no range,
// pass. A uint64 above every int64 is above every range.
func (d *decoder) integerInRange(goPath, path string, given any) bool {
	bound, bounded := d.policy.Bounds[goPath]
	if !bounded {
		return true
	}

	var inside bool

	switch num := given.(type) {
	case uint64:
		inside = false
		if num <= math.MaxInt64 {
			inside = int64(num) >= bound.Min && int64(num) <= bound.Max
		}
	case int, int64:
		whole, _ := asInt64(num)
		inside = whole >= bound.Min && whole <= bound.Max
	default:
		return true
	}

	if !inside {
		d.failf(path, "expected a number from %d to %d", bound.Min, bound.Max)
	}

	return inside
}

func (d *decoder) integer(target reflect.Value, given any, path, goPath string) {
	num, ok := asInt64(given)
	if !ok || target.OverflowInt(num) {
		d.failf(path, "expected %s", describe(target.Type()))

		return
	}

	if d.inRange(goPath, path, num, false) {
		target.SetInt(num)
	}
}

func (d *decoder) unsigned(target reflect.Value, given any, path, goPath string) {
	if big, isBig := given.(uint64); isBig && big > math.MaxInt64 {
		// above every range (a range is made of int64): only a field with no range takes it
		bound, bounded := d.policy.Bounds[goPath]

		switch {
		case target.OverflowUint(big):
			d.failf(path, "expected %s", describe(target.Type()))
		case bounded:
			d.outOfRange(bound, path, false)
		default:
			target.SetUint(big)
		}

		return
	}

	num, ok := asInt64(given)
	if !ok || num < 0 || target.OverflowUint(uint64(num)) {
		d.failf(path, "expected %s", describe(target.Type()))

		return
	}

	if d.inRange(goPath, path, num, false) {
		target.SetUint(uint64(num))
	}
}

func asInt64(given any) (int64, bool) {
	switch num := given.(type) {
	case int:
		return int64(num), true
	case int64:
		return num, true
	case uint64:
		if num <= math.MaxInt64 {
			return int64(num), true
		}
	}

	return 0, false
}

func asFloat(given any) (float64, bool) {
	if f, ok := given.(float64); ok {
		return f, true
	}

	if big, isBig := given.(uint64); isBig {
		return float64(big), true
	}

	num, ok := asInt64(given)

	return float64(num), ok
}

func isInt(k reflect.Kind) bool {
	return k == reflect.Int || k == reflect.Int8 || k == reflect.Int16 || k == reflect.Int32 || k == reflect.Int64
}

func isUint(k reflect.Kind) bool {
	return k == reflect.Uint || k == reflect.Uint8 || k == reflect.Uint16 || k == reflect.Uint32 || k == reflect.Uint64
}

func describe(t reflect.Type) string {
	switch kind := t.Kind(); {
	case kind == reflect.Bool:
		return "a boolean"
	case kind == reflect.String:
		return "a string"
	case isInt(kind):
		return "an integer"
	case isUint(kind):
		return "a non-negative integer"
	case kind == reflect.Float32 || kind == reflect.Float64:
		return "a number"
	case kind == reflect.Pointer:
		return describe(t.Elem())
	}

	return t.Kind().String()
}

// unsettable says why YAML cannot carry a value of type t, or "" when it can. Only the types that the libraries use
// in an options struct matter: a func, an interface, a channel, an array, a complex number, a time, and TLS material
// (a TLS setting has its own typed section of the connection).
func unsettable(t reflect.Type) string {
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}

	kind := t.Kind()

	switch {
	case slices.Contains(unsettableKinds(), kind):
		return kind.String()
	case kind == reflect.Struct && (t.PkgPath() == "crypto/tls" || t.PkgPath() == "crypto/x509"):
		return "TLS material: use the tls section"
	case t == reflect.TypeFor[time.Time]():
		return "a point in time"
	case kind == reflect.Slice || kind == reflect.Map:
		return unsettable(t.Elem())
	}

	return ""
}

// unsettableKinds are the kinds that YAML cannot carry.
func unsettableKinds() []reflect.Kind {
	return []reflect.Kind{
		reflect.Func, reflect.Interface, reflect.Chan, reflect.UnsafePointer, reflect.Array, reflect.Complex64,
		reflect.Complex128, reflect.Uintptr,
	}
}

// lowerCamel is the other spelling of a field name: the leading run of capitals is lowered, except the last capital
// of the run when a lower-case letter follows it (MaxFlushDelay: maxFlushDelay, DB: db, TLSConfig: tlsConfig, SelectDB:
// selectDB).
func lowerCamel(name string) string {
	runes := []rune(name)
	end := 0

	for end < len(runes) && unicode.IsUpper(runes[end]) {
		end++
	}

	if end > 1 && end < len(runes) && unicode.IsLower(runes[end]) {
		end--
	}

	for i := range end {
		runes[i] = unicode.ToLower(runes[i])
	}

	return string(runes)
}

// fieldIndex maps both spellings of each exported field name to the position of the field.
func fieldIndex(t reflect.Type) map[string]int {
	index := make(map[string]int, spellings*t.NumField())

	for i := range t.NumField() {
		field := t.Field(i)
		if !field.IsExported() {
			continue
		}

		index[field.Name] = i
		index[lowerCamel(field.Name)] = i
	}

	return index
}

func sortedKeys(m map[string]any) []string {
	keys := slices.AppendSeq(make([]string, 0, len(m)), maps.Keys(m))

	slices.Sort(keys)

	return keys
}

// nearest is the names closest to key: the lowerCamel spelling of each field that a key can set, best first. A field
// that cannot be set, or that the policy refuses, is never offered.
func (d *decoder) nearest(key string, t reflect.Type, goPath string) []string {
	names := make([]string, 0, t.NumField())

	for field := range t.Fields() {
		if !field.IsExported() || unsettable(field.Type) != "" {
			continue
		}

		if _, refused := d.policy.Refused[join(goPath, field.Name)]; !refused {
			names = append(names, lowerCamel(field.Name))
		}
	}

	slices.Sort(names)

	want := strings.ToLower(key)

	slices.SortStableFunc(names, func(a, b string) int {
		return editDistance(want, strings.ToLower(a)) - editDistance(want, strings.ToLower(b))
	})

	if len(names) > maxSuggestions {
		names = names[:maxSuggestions]
	}

	return names
}

func editDistance(left, right string) int {
	prev := make([]int, len(right)+1)
	for col := range prev {
		prev[col] = col
	}

	for i := 1; i <= len(left); i++ {
		cur := make([]int, len(right)+1)
		cur[0] = i

		for col := 1; col <= len(right); col++ {
			cost := 1
			if left[i-1] == right[col-1] {
				cost = 0
			}

			cur[col] = min(prev[col]+1, cur[col-1]+1, prev[col-1]+cost)
		}

		prev = cur
	}

	return prev[len(right)]
}

func join(path, name string) string {
	if path == "" {
		return name
	}

	return path + "." + name
}

// Settable lists the dotted Go paths of the fields of t that a YAML mapping can set: every exported field that
// [unsettable] does not rule out and the policy does not refuse, structs included and followed, also through the
// element types of slices and maps. A test walks it to classify the fields of a library struct.
func Settable(t reflect.Type, policy Policy) []string {
	leaves := collect(t, "", 0, policy)
	out := make([]string, len(leaves))

	for i, one := range leaves {
		out[i] = one.path
	}

	slices.Sort(out)

	return out
}

func collect(t reflect.Type, prefix string, depth int, policy Policy) []leaf {
	if depth > maxDepth {
		return nil
	}

	var out []leaf

	for field := range t.Fields() {
		path := join(prefix, field.Name)
		_, refused := policy.Refused[path]

		if !field.IsExported() || refused || unsettable(field.Type) != "" {
			continue
		}

		out = append(out, leaf{path: path, typ: field.Type})

		if elem := structOf(field.Type); elem != nil {
			out = append(out, collect(elem, path, depth+1, policy)...)
		}
	}

	return out
}

// structOf is the struct that a field type holds, through pointers, slices and maps, or nil.
func structOf(t reflect.Type) reflect.Type {
	for t.Kind() == reflect.Pointer || t.Kind() == reflect.Slice || t.Kind() == reflect.Map {
		t = t.Elem()
	}

	if t.Kind() == reflect.Struct {
		return t
	}

	return nil
}

// Unclassified lists the settable fields of t whose names look like a credential (password, secret, token, credential,
// username, auth, key, cert and the other words of [credentialName]) that the policy neither refuses nor lists as
// reviewed safe, and the entries of the policy that name no field of t. Both lists must be empty: a library upgrade
// that adds a field with such a name, or renames one, then fails a test instead of opening a hole.
func Unclassified(t reflect.Type, policy Policy) ([]string, []string) {
	var unclassified, stale []string

	for _, path := range Settable(t, policy) {
		name := path[strings.LastIndex(path, ".")+1:]
		_, safe := policy.ReviewedSafe[path]

		if credentialName.MatchString(name) && !safe {
			unclassified = append(unclassified, path)
		}
	}

	for path := range policy.Refused {
		if !hasField(t, path) {
			stale = append(stale, path)
		}
	}

	for path := range policy.ReviewedSafe {
		if !hasField(t, path) {
			stale = append(stale, path)
		}
	}

	slices.Sort(stale)

	return unclassified, stale
}

// Unbounded lists the settable numeric fields of t (integers, unsigned integers, floats and durations) that the policy
// gives no range, and the ranges of the policy that name no such field. Both lists must be empty: a field of a size
// that the library allocates, or that can make it panic, is then never open to a number that crashes the process.
func Unbounded(t reflect.Type, policy Policy) ([]string, []string) {
	var unbounded []string

	numeric := map[string]bool{}

	for _, one := range collect(t, "", 0, policy) {
		kind := one.typ.Kind()
		for kind == reflect.Pointer {
			one.typ = one.typ.Elem()
			kind = one.typ.Kind()
		}

		if (kind >= reflect.Int && kind <= reflect.Float64) || one.typ == reflect.TypeFor[time.Duration]() {
			numeric[one.path] = true

			if _, ok := policy.Bounds[one.path]; !ok {
				unbounded = append(unbounded, one.path)
			}
		}
	}

	var stale []string

	for path := range policy.Bounds {
		if !numeric[path] {
			stale = append(stale, path)
		}
	}

	slices.Sort(unbounded)
	slices.Sort(stale)

	return unbounded, stale
}

// hasField reports whether the dotted path names a field of t, settable or not (a refused func has a name too).
func hasField(t reflect.Type, path string) bool {
	head, rest, nested := strings.Cut(path, ".")

	field, ok := t.FieldByName(head)
	if !ok {
		return false
	}

	if !nested {
		return true
	}

	elem := structOf(field.Type)

	return elem != nil && hasField(elem, rest)
}
