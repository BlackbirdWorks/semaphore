package dto

import (
	"errors"
	"fmt"
	"reflect"
	"slices"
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
// [time.Time] field is made a UTC time with the AsTime method of the library, and the tree is decoded into out. A
// file with such a date that cannot be read that way is an error: it is never decoded in the zone of the machine.
func unmarshalTOML(data []byte, out any) error {
	if !hasLocalDate(data) {
		return wrapTOML(toml.Unmarshal(data, out))
	}

	err := decodeUTC(data, out)
	if err == nil {
		return nil
	}

	// the decode of the file itself gives the error of a file that is not valid, with the position of the fault
	if plain := toml.Unmarshal(data, reflect.New(reflect.TypeOf(out).Elem()).Interface()); plain != nil {
		return wrapTOML(plain)
	}

	return err
}

// errUTCConversion is the error of a file that is valid and has a date with no offset, but that cannot be read with
// that date as UTC: a decode with the library alone would give the date in the zone of the machine.
var errUTCConversion = errors.New("a date with no offset needs the file to be read as a tree, which this file does not allow")

// errCaseVariantKeys is the error of a file that has, in one table, two keys that differ only in case and that read
// into the same field: which of them wins depends on the order of the keys in the file, which the tree has lost.
var errCaseVariantKeys = errors.New("two keys of one table differ only in case, and the file has a date with no offset")

// decodeUTC decodes the file into out with its dates of no offset read as UTC.
func decodeUTC(data []byte, out any) error {
	var tree map[string]any

	if err := toml.Unmarshal(data, &tree); err != nil {
		return fmt.Errorf("%w: %w", errUTCConversion, err)
	}

	if _, err := utcDates(tree, reflect.TypeOf(out).Elem()); err != nil {
		return err
	}

	text, err := toml.Marshal(tree)
	if err != nil {
		return fmt.Errorf("%w: %w", errUTCConversion, err)
	}

	// the text is a new one: an error of it has no line or column of the file of the author
	if err := toml.Unmarshal(text, out); err != nil {
		return fmt.Errorf("%w: %w", errUTCConversion, err)
	}

	return nil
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
func utcDates(node any, target reflect.Type) (any, error) {
	kind := target.Kind()

	if kind == reflect.Pointer {
		return utcDates(node, target.Elem())
	}

	if kind == reflect.Struct {
		return utcStruct(node, target)
	}

	if items, ok := node.([]any); ok && (kind == reflect.Slice || kind == reflect.Array) {
		for i := range items {
			var err error

			if items[i], err = utcDates(items[i], target.Elem()); err != nil {
				return nil, err
			}
		}
	}

	if table, ok := node.(map[string]any); ok && kind == reflect.Map {
		for key, value := range table {
			var err error

			if table[key], err = utcDates(value, target.Elem()); err != nil {
				return nil, err
			}
		}
	}

	return node, nil
}

// utcStruct is [utcDates] for a struct: the [time.Time] itself, or the table that holds its fields.
func utcStruct(node any, target reflect.Type) (any, error) {
	if target == reflect.TypeFor[time.Time]() {
		switch date := node.(type) {
		case toml.LocalDateTime:
			return date.AsTime(time.UTC), nil
		case toml.LocalDate:
			return date.AsTime(time.UTC), nil
		case toml.LocalTime:
			return time.Date(0, time.January, 1, date.Hour, date.Minute, date.Second, date.Nanosecond, time.UTC), nil
		}

		return node, nil
	}

	table, ok := node.(map[string]any)
	if !ok {
		return node, nil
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
			if _, err := utcDates(table, field.Type); err != nil {
				return nil, err
			}

			continue
		}

		if name == "" {
			name = field.Name
		}

		keys := tableKeys(table, name)
		if len(keys) > 1 {
			// the library takes the one that comes last in the file, and the tree (a map, then a sorted text) has lost
			// that order: another key would win, and a date elsewhere in the file would change an unrelated setting
			return nil, fmt.Errorf("%w: %q", errCaseVariantKeys, keys)
		}

		for _, key := range keys {
			var err error

			if table[key], err = utcDates(table[key], field.Type); err != nil {
				return nil, err
			}
		}
	}

	return table, nil
}

// tableKeys are the keys of the table that go-toml may read into the field of that name: the name, and the names that
// have the same letters in another case, sorted.
func tableKeys(table map[string]any, name string) []string {
	var keys []string

	for key := range table {
		if key == name || strings.EqualFold(key, name) {
			keys = append(keys, key)
		}
	}

	slices.Sort(keys)

	return keys
}
