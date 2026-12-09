package validate

import (
	"cmp"
	"fmt"
	"reflect"
	"slices"
	"strconv"
	"strings"
)

// keyOf returns the key a field has in the document: its yaml name, else its json name, else its Go name. The bool
// is true for a field that yaml writes into its parent.
func keyOf(field *reflect.StructField) (string, bool) {
	for _, tagName := range []string{"yaml", "json"} {
		name, options, _ := strings.Cut(field.Tag.Get(tagName), ",")

		if tagName == "yaml" && strings.Contains(","+options+",", ",inline,") {
			return field.Name, true
		}

		if name != "" {
			return name, false
		}
	}

	return field.Name, false
}

// reading is one way to read a namespace: the path in the document and the rule tag of the last field on it.
type reading struct{ path, tag string }

// relativePaths turns the namespace of the library (RootType.field.list[2].key) into the paths of the document by
// walking root: a name becomes its key, an inline struct vanishes, a map key follows a dot and an index stays in
// brackets. The tag of a reading is the rule tag of the last field on the path.
//
// The namespace does not say where a map key ends (a key may hold brackets and dots), so the walk goes along the
// value and returns every reading that leads to a field that exists (the keys "a][b"/"c" and "a"/"b][c" both give
// a][b][c). reported is the offending value the library names: when it is not nil, only the readings whose value is
// that value are returned (convert gives the value the library sees: a type that [Validator.Type] converts is compared
// as its converted form), and when none is, all of them. Only when no key leads anywhere (a value that is no longer
// there), the first bracket that closes a key decides. The result is never empty. A report with no value (a struct
// rule through [Report]) cannot tell the readings apart: it takes them in turn, so the paths exist but may name a
// neighbour entry.
func relativePaths(
	root reflect.Value, namespace string, reported any, memo keyMemo, convert func(reflect.Value) any,
) []reading {
	rest := namespace

	// the library starts the namespace with the name of the type, and with nothing for an unnamed struct
	if named := deref(root.Type()); named != nil && named.Name() != "" {
		_, after, found := strings.Cut(namespace, ".")
		if !found {
			return []reading{{}}
		}

		rest = after
	}

	var all, same []reading

	// skip passes over that many complete readings: the walk fails when there are fewer
	for skip := 0; ; skip++ {
		start := walker{strict: true, skip: skip, memo: memo}

		path, tag, ok := start.walk(root.Type(), root, rest)
		if !ok || start.skip > 0 {
			break
		}

		all = append(all, reading{path, tag})

		if reported == nil || start.leaf.IsValid() && start.leaf.CanInterface() &&
			reflect.DeepEqual(convert(start.leaf), reported) {
			same = append(same, reading{path, tag})
		}
	}

	switch {
	case len(same) > 0:
		return same
	case len(all) > 0:
		return all
	}

	loose := walker{}
	path, tag, _ := loose.walk(root.Type(), reflect.Value{}, rest)

	return []reading{{path, tag}}
}

// walker follows a namespace along a type and, when it has one, along the value of that type. In strict mode a step
// that the value cannot take fails, so that the caller tries another reading of a map key.
type walker struct {
	// memo holds the sorted keys of the maps met so far in this call of [Validator.Validate]
	memo keyMemo
	// leaf is the value at the end of the last complete walk
	leaf reflect.Value
	// skip is the number of complete readings that are passed over
	skip   int
	strict bool
	// reached tells the walk of a map key that the walk below it has chosen its reading already
	reached bool
}

// mapKey is a key of a map value with the text the namespace spells for it.
type mapKey struct {
	key  reflect.Value
	text string
}

// keyMemo holds the sorted keys of each map by the identity of the map, for the length of one call of
// [Validator.Validate]: the sort runs once for each map, not once for each violation.
type keyMemo map[uintptr][]mapKey

// passOver is called by the walk of a map key whose key led to a complete reading: the innermost key counts the
// reading and it reports whether the reading is one to pass over.
func (w *walker) passOver() bool {
	if !w.reached && w.skip > 0 {
		w.skip--

		return true
	}

	w.reached = true

	return false
}

// cursor is the place of a walk: the type, the value (invalid when there is none) and the rest of the namespace.
type cursor struct {
	typ  reflect.Type
	val  reflect.Value
	rest string
}

// walk returns the path and the rule tag of the rest of the namespace below typ (the value val, invalid when there
// is none).
func (w *walker) walk(typ reflect.Type, val reflect.Value, rest string) (string, string, bool) {
	var (
		path strings.Builder
		tag  string
	)

	pos := cursor{typ: typ, val: val, rest: rest}

	for pos.rest != "" {
		pos.typ, pos.val = settle(pos.typ, pos.val)

		var ok bool

		switch pos.rest[0] {
		case '.':
			pos.rest = pos.rest[1:]
			ok = true
		case '[':
			pos, ok = w.bracket(pos, &path, &tag)
		default:
			pos, ok = w.field(pos, &path, &tag)
		}

		if !ok {
			return "", "", false
		}
	}

	if pos.val.IsValid() {
		_, w.leaf = settle(pos.typ, pos.val)
	}

	return path.String(), tag, true
}

// settle looks through pointers and interfaces: the value inside tells the type of an interface.
func settle(typ reflect.Type, val reflect.Value) (reflect.Type, reflect.Value) {
	for {
		switch {
		case typ != nil && typ.Kind() == reflect.Pointer:
			typ = typ.Elem()

			if val.IsValid() {
				val = indirect(val)
			}
		case typ != nil && typ.Kind() == reflect.Interface && val.IsValid() && !val.IsNil():
			val = val.Elem()
			typ = val.Type()
		default:
			return typ, val
		}
	}
}

// indirect is what a pointer value points to, an invalid value for nil.
func indirect(val reflect.Value) reflect.Value {
	if val.Kind() != reflect.Pointer || val.IsNil() {
		return reflect.Value{}
	}

	return val.Elem()
}

// bracket reads one map key or slice index at the start of the rest: it writes it to the path and returns the place
// of the element.
func (w *walker) bracket(pos cursor, path *strings.Builder, tag *string) (cursor, bool) {
	if pos.typ != nil && pos.typ.Kind() == reflect.Map {
		return w.mapKey(pos, path, tag)
	}

	end := keyEnd(pos.rest)
	index := pos.rest[1:end]
	next := cursor{rest: pos.rest[end+1:]}

	if pos.typ != nil && (pos.typ.Kind() == reflect.Slice || pos.typ.Kind() == reflect.Array) {
		next.typ = pos.typ.Elem()

		position, err := strconv.Atoi(index)
		if err == nil && pos.val.IsValid() && position >= 0 && position < pos.val.Len() {
			next.val = pos.val.Index(position)
		}
	}

	_, _ = path.WriteString("[" + index + "]")

	return next, true
}

// mapKey reads a map key. Of the keys of the value, the one that the namespace spells and below which the rest of the
// namespace leads to a field that exists is the key.
func (w *walker) mapKey(pos cursor, path *strings.Builder, tag *string) (cursor, bool) {
	if !w.strict || !pos.val.IsValid() {
		end := keyEnd(pos.rest)

		_, _ = path.WriteString("." + pos.rest[1:end])

		return cursor{typ: pos.typ.Elem(), rest: pos.rest[end+1:]}, true
	}

	for _, entry := range w.sortedKeys(pos.val) {
		key, spelled := entry.key, entry.text

		after, found := keyRest(pos.rest, spelled)
		if !found {
			continue
		}

		w.reached = false

		below, belowTag, ok := w.walk(pos.typ.Elem(), pos.val.MapIndex(key), after)
		if !ok {
			continue
		}

		if w.passOver() {
			continue
		}

		_, _ = path.WriteString("." + spelled)

		if below != "" && below[0] != '[' && below[0] != '.' {
			_ = path.WriteByte('.')
		}

		_, _ = path.WriteString(below)

		if after != "" {
			*tag = belowTag
		}

		// the rest is done: the walk of the caller has nothing left
		return cursor{}, true
	}

	return cursor{}, false
}

// keyRest cuts the key as spelled in brackets off the start of rest; the key ends there only when a dot, another
// bracket or the end follows.
func keyRest(rest, spelled string) (string, bool) {
	after, found := strings.CutPrefix(rest, "["+spelled+"]")
	if !found || after != "" && after[0] != '.' && after[0] != '[' {
		return "", false
	}

	return after, true
}

// opaque reports whether a struct reads itself from the document (a method that decodes it) or has no exported field,
// so that the names below it are not the names of Go fields.
func opaque(typ reflect.Type) bool {
	if typ.Kind() != reflect.Struct {
		return false
	}

	pointer := reflect.PointerTo(typ)
	for _, method := range []string{"UnmarshalYAML", "UnmarshalJSON", "UnmarshalText"} {
		if _, found := pointer.MethodByName(method); found {
			return true
		}
	}

	return !slices.ContainsFunc(slices.Collect(typ.Fields()), func(field reflect.StructField) bool {
		return field.IsExported()
	})
}

// sortedKeys are the keys of a map, the longest text first (a longer key that the namespace spells is the better
// reading), then by text, so that the choice does not depend on the order of the map. The result is kept in the memo.
func (w *walker) sortedKeys(val reflect.Value) []mapKey {
	id := val.Pointer()
	if keys, ok := w.memo[id]; ok {
		return keys
	}

	raw := val.MapKeys()
	keys := make([]mapKey, len(raw))

	for i, key := range raw {
		keys[i] = mapKey{key: key, text: fmt.Sprint(key.Interface())}
	}

	slices.SortFunc(keys, func(left, right mapKey) int {
		return cmp.Or(cmp.Compare(len(right.text), len(left.text)), cmp.Compare(left.text, right.text))
	})

	if w.memo != nil {
		w.memo[id] = keys
	}

	return keys
}

// field writes the key of the field at the start of the rest and returns the place of its value.
func (w *walker) field(pos cursor, path *strings.Builder, tag *string) (cursor, bool) {
	end := strings.IndexAny(pos.rest, ".[")
	if end < 0 {
		end = len(pos.rest)
	}

	name := pos.rest[:end]
	next := cursor{rest: pos.rest[end:]}

	// a type that decodes itself (a secret) reports keys that no Go field has: whatever follows is accepted, so that the
	// map key above it is chosen by the keys of the map alone
	if pos.typ != nil && opaque(pos.typ) {
		writeKey(path, name)

		return next, true
	}
	// a name that the value does not have is a failed reading only when there is a value to read
	missing := !w.strict || !pos.val.IsValid()

	if pos.typ == nil || pos.typ.Kind() != reflect.Struct {
		writeKey(path, name)

		return next, missing
	}

	for i := range pos.typ.NumField() {
		field := pos.typ.Field(i)
		key, inline := keyOf(&field)

		if key != name {
			continue
		}

		if !inline {
			writeKey(path, name)
		}

		*tag = field.Tag.Get(TagName)
		next.typ = field.Type

		if pos.val.IsValid() {
			next.val = pos.val.Field(i)
		}

		return next, true
	}

	writeKey(path, name)

	return next, missing
}

func writeKey(path *strings.Builder, name string) {
	if path.Len() > 0 {
		_ = path.WriteByte('.')
	}

	_, _ = path.WriteString(name)
}

func deref(typ reflect.Type) reflect.Type {
	for typ != nil && typ.Kind() == reflect.Pointer {
		typ = typ.Elem()
	}

	return typ
}

// keyEnd is the index of the bracket that closes the key at the start of rest ("[key]..."). A key may hold a bracket:
// the one that closes it is followed by a dot, another key or the end.
func keyEnd(rest string) int {
	for from := 1; from < len(rest); from++ {
		if rest[from] != ']' {
			continue
		}

		if from == len(rest)-1 || rest[from+1] == '.' || rest[from+1] == '[' {
			return from
		}
	}

	return len(rest) - 1
}
