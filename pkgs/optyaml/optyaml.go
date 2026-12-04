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
	"math"
	"reflect"
	"regexp"
	"slices"
	"sort"
	"strings"
	"time"
	"unicode"
)

// ErrSetting is the class of every error of the package.
var ErrSetting = errors.New("invalid client setting")

// maxDepth bounds the nesting of structs: the option structs of the libraries are shallow.
const maxDepth = 8

// maxSuggestions is the number of names an unknown key is offered.
const maxSuggestions = 3

// Policy classifies the fields of one options struct.
type Policy struct {
	// Refused maps the dotted Go path of a field ("Password", "Dialer.Timeout") to the text that tells what to use
	// instead. A refused field is never set from YAML, whatever its type.
	Refused map[string]string
	// ReviewedSafe lists the dotted paths of fields whose names look like a credential (see [Unclassified]) and that
	// were read and found to hold none, with the reason.
	ReviewedSafe map[string]string
}

// credentialName matches the names of the fields that may carry a credential.
var credentialName = regexp.MustCompile(`(?i)pass|secret|token|credential|username|auth|key|cert`)

// Decode sets the fields of dst, a pointer to a struct, from raw, the decoded YAML mapping. Fields that raw does not
// name keep their value. Every problem is reported, in the order of the keys, each with its path ("client.Dialer.X").
func Decode(dst any, raw map[string]any, policy Policy) error {
	value := reflect.ValueOf(dst)
	if value.Kind() != reflect.Pointer || value.IsNil() || value.Elem().Kind() != reflect.Struct {
		return fmt.Errorf("%w: the target is not a pointer to a struct", ErrSetting)
	}

	d := decoder{policy: policy}
	d.structValue(value.Elem(), raw, "client", "", 0)

	return errors.Join(d.errs...)
}

type decoder struct {
	policy Policy
	errs   []error
}

func (d *decoder) fail(path, format string, args ...any) {
	d.errs = append(d.errs, fmt.Errorf("%s: %w: %s", path, ErrSetting, fmt.Sprintf(format, args...)))
}

// structValue sets the fields of v from the mapping raw. path is the path in messages, goPath the dotted Go name that
// the policy knows the field by.
func (d *decoder) structValue(v reflect.Value, raw map[string]any, path, goPath string, depth int) {
	if depth > maxDepth {
		d.fail(path, "nested too deep")

		return
	}

	index := fieldIndex(v.Type())

	for _, key := range sortedKeys(raw) {
		keyPath := path + "." + key

		pos, ok := index[key]
		if !ok {
			d.fail(keyPath, "unknown key; the nearest names are %s", strings.Join(nearest(key, index), ", "))

			continue
		}

		field := v.Type().Field(pos)
		fieldPath := join(goPath, field.Name)

		if hint, refused := d.policy.Refused[fieldPath]; refused {
			d.fail(keyPath, "refused: %s", hint)

			continue
		}

		d.value(v.Field(pos), raw[key], keyPath, fieldPath, depth)
	}
}

// value sets one field from the decoded YAML value x.
func (d *decoder) value(v reflect.Value, x any, path, goPath string, depth int) {
	t := v.Type()

	if why := unsettable(t); why != "" {
		d.fail(path, "cannot be set from YAML (%s)", why)

		return
	}

	if x == nil {
		d.fail(path, "expected %s, got null", describe(t))

		return
	}

	switch {
	case t.Kind() == reflect.Pointer:
		elem := reflect.New(t.Elem())
		d.value(elem.Elem(), x, path, goPath, depth)
		v.Set(elem)
	case t == reflect.TypeFor[time.Duration]():
		d.duration(v, x, path)
	case t.Kind() == reflect.Struct:
		mapping, ok := x.(map[string]any)
		if !ok {
			d.fail(path, "expected a mapping")

			return
		}

		d.structValue(v, mapping, path, goPath, depth+1)
	case t.Kind() == reflect.Slice:
		d.slice(v, x, path, goPath, depth)
	case t.Kind() == reflect.Map:
		d.mapValue(v, x, path, goPath, depth)
	default:
		d.scalar(v, x, path)
	}
}

func (d *decoder) duration(v reflect.Value, x any, path string) {
	text, ok := x.(string)
	if !ok {
		d.fail(path, "expected a duration written as a string such as 5s")

		return
	}

	parsed, err := time.ParseDuration(text)
	if err != nil {
		d.fail(path, "expected a duration such as 5s or 1m30s")

		return
	}

	v.SetInt(int64(parsed))
}

func (d *decoder) slice(v reflect.Value, x any, path, goPath string, depth int) {
	items, ok := x.([]any)
	if !ok {
		d.fail(path, "expected a list")

		return
	}

	out := reflect.MakeSlice(v.Type(), len(items), len(items))

	for i, item := range items {
		d.value(out.Index(i), item, fmt.Sprintf("%s[%d]", path, i), goPath, depth)
	}

	v.Set(out)
}

func (d *decoder) mapValue(v reflect.Value, x any, path, goPath string, depth int) {
	mapping, ok := x.(map[string]any)
	if !ok || v.Type().Key().Kind() != reflect.String {
		d.fail(path, "expected a mapping with string keys")

		return
	}

	out := reflect.MakeMapWithSize(v.Type(), len(mapping))

	for _, key := range sortedKeys(mapping) {
		elem := reflect.New(v.Type().Elem()).Elem()
		d.value(elem, mapping[key], path+"."+key, goPath, depth)
		out.SetMapIndex(reflect.ValueOf(key).Convert(v.Type().Key()), elem)
	}

	v.Set(out)
}

// scalar sets a boolean, a number or a string. No coercion: 1 is no boolean and 3 is no string.
func (d *decoder) scalar(v reflect.Value, x any, path string) {
	t := v.Type()

	switch {
	case t.Kind() == reflect.Bool:
		if b, ok := x.(bool); ok {
			v.SetBool(b)

			return
		}
	case t.Kind() == reflect.String:
		if s, ok := x.(string); ok {
			v.SetString(s)

			return
		}
	case isInt(t.Kind()):
		d.integer(v, x, path)

		return
	case isUint(t.Kind()):
		d.unsigned(v, x, path)

		return
	case t.Kind() == reflect.Float32 || t.Kind() == reflect.Float64:
		if f, ok := asFloat(x); ok && !math.IsInf(f, 0) && !math.IsNaN(f) && !v.OverflowFloat(f) {
			v.SetFloat(f)

			return
		}
	}

	d.fail(path, "expected %s", describe(t))
}

func (d *decoder) integer(v reflect.Value, x any, path string) {
	n, ok := asInt64(x)
	if !ok || v.OverflowInt(n) {
		d.fail(path, "expected %s", describe(v.Type()))

		return
	}

	v.SetInt(n)
}

func (d *decoder) unsigned(v reflect.Value, x any, path string) {
	n, ok := asInt64(x)
	if big, isBig := x.(uint64); isBig {
		if v.OverflowUint(big) {
			d.fail(path, "expected %s", describe(v.Type()))

			return
		}

		v.SetUint(big)

		return
	}

	if !ok || n < 0 || v.OverflowUint(uint64(n)) {
		d.fail(path, "expected %s", describe(v.Type()))

		return
	}

	v.SetUint(uint64(n))
}

func asInt64(x any) (int64, bool) {
	switch n := x.(type) {
	case int:
		return int64(n), true
	case int64:
		return n, true
	case uint64:
		if n <= math.MaxInt64 {
			return int64(n), true
		}
	}

	return 0, false
}

func asFloat(x any) (float64, bool) {
	if f, ok := x.(float64); ok {
		return f, true
	}

	n, ok := asInt64(x)

	return float64(n), ok
}

func isInt(k reflect.Kind) bool {
	return k == reflect.Int || k == reflect.Int8 || k == reflect.Int16 || k == reflect.Int32 || k == reflect.Int64
}

func isUint(k reflect.Kind) bool {
	return k == reflect.Uint || k == reflect.Uint8 || k == reflect.Uint16 || k == reflect.Uint32 || k == reflect.Uint64
}

func describe(t reflect.Type) string {
	switch k := t.Kind(); {
	case k == reflect.Bool:
		return "a boolean"
	case k == reflect.String:
		return "a string"
	case isInt(k):
		return "an integer"
	case isUint(k):
		return "a non-negative integer"
	case k == reflect.Float32 || k == reflect.Float64:
		return "a number"
	case k == reflect.Pointer:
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

	switch t.Kind() {
	case reflect.Func, reflect.Interface, reflect.Chan, reflect.UnsafePointer, reflect.Array, reflect.Complex64,
		reflect.Complex128, reflect.Uintptr:
		return t.Kind().String()
	case reflect.Struct:
		switch {
		case t.PkgPath() == "crypto/tls" || t.PkgPath() == "crypto/x509":
			return "TLS material: use the tls section"
		case t == reflect.TypeFor[time.Time]():
			return "a point in time"
		}
	case reflect.Slice, reflect.Map:
		return unsettable(t.Elem())
	default:
	}

	return ""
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
	index := make(map[string]int, 2*t.NumField())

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
	keys := make([]string, 0, len(m))
	for key := range m {
		keys = append(keys, key)
	}

	sort.Strings(keys)

	return keys
}

// nearest is the names closest to key, the lowerCamel spelling of each field, best first.
func nearest(key string, index map[string]int) []string {
	names := make([]string, 0, len(index)/2)

	for name := range index {
		if name == lowerCamel(name) {
			names = append(names, name)
		}
	}

	sort.Strings(names)

	want := strings.ToLower(key)

	slices.SortStableFunc(names, func(a, b string) int {
		return editDistance(want, strings.ToLower(a)) - editDistance(want, strings.ToLower(b))
	})

	if len(names) > maxSuggestions {
		names = names[:maxSuggestions]
	}

	return names
}

func editDistance(a, b string) int {
	prev := make([]int, len(b)+1)
	for j := range prev {
		prev[j] = j
	}

	for i := 1; i <= len(a); i++ {
		cur := make([]int, len(b)+1)
		cur[0] = i

		for j := 1; j <= len(b); j++ {
			cost := 1
			if a[i-1] == b[j-1] {
				cost = 0
			}

			cur[j] = min(prev[j]+1, cur[j-1]+1, prev[j-1]+cost)
		}

		prev = cur
	}

	return prev[len(b)]
}

func join(path, name string) string {
	if path == "" {
		return name
	}

	return path + "." + name
}

// Settable lists the dotted Go paths of the fields of t that a YAML mapping can set: every exported field that
// [unsettable] does not rule out, structs included and followed. A test walks it to classify the fields of a library
// struct.
func Settable(t reflect.Type) []string {
	var out []string

	collect(t, "", 0, &out)
	sort.Strings(out)

	return out
}

func collect(t reflect.Type, prefix string, depth int, out *[]string) {
	if depth > maxDepth {
		return
	}

	for field := range t.Fields() {
		if !field.IsExported() || unsettable(field.Type) != "" {
			continue
		}

		path := join(prefix, field.Name)
		*out = append(*out, path)

		elem := field.Type
		for elem.Kind() == reflect.Pointer {
			elem = elem.Elem()
		}

		if elem.Kind() == reflect.Struct {
			collect(elem, path, depth+1, out)
		}
	}
}

// Unclassified lists the settable fields of t whose names look like a credential (password, secret, token, credential,
// username, auth, key, cert) that the policy neither refuses nor lists as reviewed safe, and the entries of the policy
// that name no field of t. Both lists must be empty: a library upgrade that adds a field with such a name, or renames
// one, then fails a test instead of opening a hole.
func Unclassified(t reflect.Type, policy Policy) (unclassified, stale []string) {
	settable := Settable(t)

	for _, path := range settable {
		name := path[strings.LastIndex(path, ".")+1:]
		_, refused := policy.Refused[path]
		_, safe := policy.ReviewedSafe[path]

		if credentialName.MatchString(name) && !refused && !safe {
			unclassified = append(unclassified, path)
		}
	}

	known := func(path string) bool {
		if slices.Contains(settable, path) {
			return true
		}

		return hasField(t, path)
	}

	for path := range policy.Refused {
		if !known(path) {
			stale = append(stale, path)
		}
	}

	for path := range policy.ReviewedSafe {
		if !known(path) {
			stale = append(stale, path)
		}
	}

	sort.Strings(stale)

	return unclassified, stale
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

	elem := field.Type
	for elem.Kind() == reflect.Pointer {
		elem = elem.Elem()
	}

	return elem.Kind() == reflect.Struct && hasField(elem, rest)
}
