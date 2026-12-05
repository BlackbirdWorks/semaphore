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

// relativePath turns the namespace of the library (RootType.field.list[2].key) into the path of the document by
// walking root: a name becomes its key, an inline struct vanishes, a map key follows a dot and an index stays in
// brackets. The second result is the rule tag of the last field on the path.
//
// The namespace does not say where a map key ends (a key may hold brackets and dots), so the walk goes along the
// value: of the keys of a map it takes the one that the rest of the namespace spells and that leads to a field that
// exists. Only when no key does (a value that is no longer there), the first bracket that closes a key decides.
func relativePath(root reflect.Value, namespace string) (string, string) {
	rest := namespace

	// the library starts the namespace with the name of the type, and with nothing for an unnamed struct
	if named := deref(root.Type()); named != nil && named.Name() != "" {
		_, after, found := strings.Cut(namespace, ".")
		if !found {
			return "", ""
		}

		rest = after
	}

	start := walker{strict: true}

	path, tag, ok := start.walk(root.Type(), root, rest)
	if ok {
		return path, tag
	}

	loose := walker{}
	path, tag, _ = loose.walk(root.Type(), reflect.Value{}, rest)

	return path, tag
}

// walker follows a namespace along a type and, when it has one, along the value of that type. In strict mode a step
// that the value cannot take fails, so that the caller tries another reading of a map key.
type walker struct{ strict bool }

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

	at := cursor{typ: typ, val: val, rest: rest}

	for at.rest != "" {
		at.typ, at.val = settle(at.typ, at.val)

		var ok bool

		switch at.rest[0] {
		case '.':
			at.rest = at.rest[1:]
			ok = true
		case '[':
			at, ok = w.bracket(at, &path, &tag)
		default:
			at, ok = w.field(at, &path, &tag)
		}

		if !ok {
			return "", "", false
		}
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
func (w *walker) bracket(at cursor, path *strings.Builder, tag *string) (cursor, bool) {
	if at.typ != nil && at.typ.Kind() == reflect.Map {
		return w.mapKey(at, path, tag)
	}

	end := keyEnd(at.rest)
	index := at.rest[1:end]
	next := cursor{rest: at.rest[end+1:]}

	if at.typ != nil && (at.typ.Kind() == reflect.Slice || at.typ.Kind() == reflect.Array) {
		next.typ = at.typ.Elem()

		position, err := strconv.Atoi(index)
		if err == nil && at.val.IsValid() && position >= 0 && position < at.val.Len() {
			next.val = at.val.Index(position)
		}
	}

	path.WriteString("[" + index + "]")

	return next, true
}

// mapKey reads a map key. Of the keys of the value, the one that the namespace spells and below which the rest of the
// namespace leads to a field that exists is the key.
func (w *walker) mapKey(at cursor, path *strings.Builder, tag *string) (cursor, bool) {
	if !w.strict || !at.val.IsValid() {
		end := keyEnd(at.rest)

		path.WriteString("." + at.rest[1:end])

		return cursor{typ: at.typ.Elem(), rest: at.rest[end+1:]}, true
	}

	for _, key := range sortedKeys(at.val) {
		spelled := fmt.Sprint(key.Interface())

		after, found := strings.CutPrefix(at.rest, "["+spelled+"]")
		if !found || after != "" && after[0] != '.' && after[0] != '[' {
			continue
		}

		below, belowTag, ok := w.walk(at.typ.Elem(), at.val.MapIndex(key), after)
		if !ok {
			continue
		}

		path.WriteString("." + spelled)

		if below != "" && below[0] != '[' {
			path.WriteByte('.')
		}

		path.WriteString(below)

		if after != "" {
			*tag = belowTag
		}

		// the rest is done: the walk of the caller has nothing left
		return cursor{}, true
	}

	return cursor{}, false
}

// sortedKeys are the keys of a map in the order of their text, so that the choice does not depend on the map.
func sortedKeys(val reflect.Value) []reflect.Value {
	keys := val.MapKeys()
	slices.SortFunc(keys, func(left, right reflect.Value) int {
		return cmp.Compare(fmt.Sprint(left.Interface()), fmt.Sprint(right.Interface()))
	})

	return keys
}

// field writes the key of the field at the start of the rest and returns the place of its value.
func (w *walker) field(at cursor, path *strings.Builder, tag *string) (cursor, bool) {
	end := strings.IndexAny(at.rest, ".[")
	if end < 0 {
		end = len(at.rest)
	}

	name := at.rest[:end]
	next := cursor{rest: at.rest[end:]}
	// a name that the value does not have is a failed reading only when there is a value to read
	missing := !w.strict || !at.val.IsValid()

	if at.typ == nil || at.typ.Kind() != reflect.Struct {
		writeKey(path, name)

		return next, missing
	}

	for i := range at.typ.NumField() {
		field := at.typ.Field(i)
		key, inline := keyOf(&field)

		if key != name {
			continue
		}

		if !inline {
			writeKey(path, name)
		}

		*tag = field.Tag.Get(TagName)
		next.typ = field.Type

		if at.val.IsValid() {
			next.val = at.val.Field(i)
		}

		return next, true
	}

	writeKey(path, name)

	return next, missing
}

func writeKey(path *strings.Builder, name string) {
	if path.Len() > 0 {
		path.WriteByte('.')
	}

	path.WriteString(name)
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
