package dto

import (
	"fmt"
	"reflect"
	"strings"
	"time"

	"github.com/pelletier/go-toml/v2"
	"github.com/pelletier/go-toml/v2/unstable"
)

// unmarshalTOML decodes a TOML flag file into out, a pointer. A date or a date-time with no offset (2030-01-01,
// 2030-01-01T12:00:00) is read as UTC, so that one file means the same instant on every server: go-toml reads it in
// the zone of the machine (time.Local) when the target is a [time.Time]. A time of day (12:00:00) is read as UTC on
// 0000-01-01. A time with an offset keeps its instant, and a date written as a string is not a TOML date.
//
// A file with no such date, the usual one, is decoded in one pass. Else the file is read into a tree, each date of a
// [time.Time] field is made a UTC time with the AsTime method of the library, and the tree is decoded into out.
func unmarshalTOML(data []byte, out any) error {
	if !hasLocalDate(data) || !decodeUTC(data, out) {
		// the decode of the file itself gives the error, with the position of the fault in the file
		return wrapTOML(toml.Unmarshal(data, out))
	}

	return nil
}

// decodeUTC decodes the file into out with its dates of no offset read as UTC, and tells if it could.
func decodeUTC(data []byte, out any) bool {
	var tree map[string]any

	if toml.Unmarshal(data, &tree) != nil {
		return false
	}

	utcDates(tree, reflect.TypeOf(out).Elem())

	text, err := toml.Marshal(tree)
	if err != nil {
		return false
	}

	// the text is a new one: an error of it has no line or column of the file of the author
	return toml.Unmarshal(text, out) == nil
}

// wrapTOML is err, which the decoder of the library gave, with its message and its type kept.
func wrapTOML(err error) error {
	if err == nil {
		return nil
	}

	return fmt.Errorf("%w", err)
}

// hasLocalDate tells if the file holds a date, a date-time with no offset or a time of day, in any place of its tree.
func hasLocalDate(data []byte) bool {
	var parser unstable.Parser

	parser.Reset(data)

	for parser.NextExpression() {
		if value := parser.Expression().Value(); value != nil && holdsLocalDate(value) {
			return true
		}
	}

	return false
}

// holdsLocalDate tells if the value is, or holds in an array or an inline table, a date or a date-time with no offset.
func holdsLocalDate(node *unstable.Node) bool {
	if node.Kind == unstable.LocalDate || node.Kind == unstable.LocalDateTime || node.Kind == unstable.LocalTime {
		return true
	}

	if node.Kind == unstable.KeyValue {
		return holdsLocalDate(node.Value())
	}

	if node.Kind != unstable.Array && node.Kind != unstable.InlineTable {
		return false
	}

	children := node.Children()

	for children.Next() {
		if holdsLocalDate(children.Node()) {
			return true
		}
	}

	return false
}

// utcDates replaces, in the tree of a TOML file, each date and date-time with no offset that the type of the target
// has as a [time.Time] by that time in UTC, and gives the new value of the node. Its other values, such as a date in
// a variation (the type of which is any), keep their form.
func utcDates(node any, target reflect.Type) any {
	kind := target.Kind()

	if kind == reflect.Pointer {
		return utcDates(node, target.Elem())
	}

	if kind == reflect.Struct {
		return utcStruct(node, target)
	}

	if items, ok := node.([]any); ok && (kind == reflect.Slice || kind == reflect.Array) {
		for i := range items {
			items[i] = utcDates(items[i], target.Elem())
		}
	}

	if table, ok := node.(map[string]any); ok && kind == reflect.Map {
		for key, value := range table {
			table[key] = utcDates(value, target.Elem())
		}
	}

	return node
}

// utcStruct is [utcDates] for a struct: the [time.Time] itself, or the table that holds its fields.
func utcStruct(node any, target reflect.Type) any {
	if target == reflect.TypeFor[time.Time]() {
		switch date := node.(type) {
		case toml.LocalDateTime:
			return date.AsTime(time.UTC)
		case toml.LocalDate:
			return date.AsTime(time.UTC)
		case toml.LocalTime:
			return time.Date(0, time.January, 1, date.Hour, date.Minute, date.Second, date.Nanosecond, time.UTC)
		}

		return node
	}

	table, ok := node.(map[string]any)
	if !ok {
		return node
	}

	for field := range target.Fields() {
		if !field.IsExported() {
			continue
		}

		name, _, _ := strings.Cut(field.Tag.Get("toml"), ",")
		if name == "-" {
			continue
		}

		if field.Anonymous && name == "" {
			utcDates(table, field.Type)

			continue
		}

		if name == "" {
			name = field.Name
		}

		// every key that reads into the field is converted: which of them the decoder takes must not matter
		for _, key := range tableKeys(table, name) {
			table[key] = utcDates(table[key], field.Type)
		}
	}

	return table
}

// tableKeys are the keys of the table that go-toml may read into the field of that name: the name, and the names that
// have the same letters in another case. The decoder takes one of them, so each one is converted.
func tableKeys(table map[string]any, name string) []string {
	var keys []string

	for key := range table {
		if key == name || strings.EqualFold(key, name) {
			keys = append(keys, key)
		}
	}

	return keys
}
