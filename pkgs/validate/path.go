package validate

import (
	"reflect"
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
func relativePath(root reflect.Type, namespace string) (string, string) {
	rest := namespace

	// the library starts the namespace with the name of the type, and with nothing for an unnamed struct
	if named := deref(root); named != nil && named.Name() != "" {
		_, after, found := strings.Cut(namespace, ".")
		if !found {
			return "", ""
		}

		rest = after
	}

	var (
		path strings.Builder
		tag  string
	)

	current := root

	for rest != "" {
		switch rest[0] {
		case '.':
			rest = rest[1:]
		case '[':
			end := keyEnd(rest)

			current = indexed(&path, current, rest[1:end])
			rest = rest[end+1:]
		default:
			end := strings.IndexAny(rest, ".[")
			if end < 0 {
				end = len(rest)
			}

			current = named(&path, &tag, current, rest[:end])
			rest = rest[end:]
		}
	}

	return path.String(), tag
}

// indexed writes one map key or slice index and returns the element type.
func indexed(path *strings.Builder, current reflect.Type, key string) reflect.Type {
	current = deref(current)

	if current != nil && current.Kind() == reflect.Map {
		path.WriteString("." + key)

		return current.Elem()
	}

	path.WriteString("[" + key + "]")

	if current != nil && (current.Kind() == reflect.Slice || current.Kind() == reflect.Array) {
		return current.Elem()
	}

	return nil
}

// named writes the key of the field called name and returns its type.
func named(path *strings.Builder, tag *string, current reflect.Type, name string) reflect.Type {
	current = deref(current)

	if current == nil || current.Kind() != reflect.Struct {
		writeKey(path, name)

		return nil
	}

	for field := range current.Fields() {
		key, inline := keyOf(&field)

		if key != name {
			continue
		}

		if !inline {
			writeKey(path, name)
		}

		*tag = field.Tag.Get(TagName)

		return field.Type
	}

	writeKey(path, name)

	return nil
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
