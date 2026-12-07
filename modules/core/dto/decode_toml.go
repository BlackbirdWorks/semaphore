package dto

import (
	"bytes"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/pelletier/go-toml/v2"
	"github.com/pelletier/go-toml/v2/unstable"

	"github.com/blackbirdworks/semaphore/pkgs/spanattr"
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
	plain := toml.Unmarshal(data, reflect.New(reflect.TypeOf(out).Elem()).Interface())
	if plain != nil {
		return wrapTOML(plain)
	}

	return err
}

// errUTCConversion is the error of a file that is valid and has a date with no offset, but that cannot be read with
// that date as UTC: a decode with the library alone would give the date in the zone of the machine.
var errUTCConversion = errors.New(
	"a date with no offset needs the file to be read as a tree, which this file does not allow",
)

// errCaseVariantKeys is the error of a file that has, in one table, two keys that differ only in case and that read
// into the same field: which of them wins depends on the order of the keys in the file, which the tree has lost.
var errCaseVariantKeys = errors.New(
	"two keys of one table differ only in case, and the file has a date with no offset",
)

// decodeUTC decodes the file into out with its dates of no offset read as UTC.
func decodeUTC(data []byte, out any) error {
	var tree map[string]any

	err := toml.Unmarshal(data, &tree)
	if err != nil {
		return fmt.Errorf("%w: %w", errUTCConversion, err)
	}

	conv := &utcConverter{}
	conv.dates(tree, reflect.TypeOf(out).Elem())

	if conv.err != nil {
		return conv.err
	}

	text, err := toml.Marshal(tree)
	if err != nil {
		return fmt.Errorf("%w: %w", errUTCConversion, err)
	}

	// the text is a new one: an error of it has no line or column of the file of the author
	err = toml.Unmarshal(text, out)
	if err != nil {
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

// utcConverter replaces, in the tree of a TOML file, the dates with no offset by UTC times. The first fault it finds
// is err: the tree must not be used then.
type utcConverter struct {
	err error
}

// dates replaces each date and date-time with no offset that the type of the target has as a [time.Time] by that
// time in UTC, and gives the new value of the node. Its other values, such as a date in a variation (the type of
// which is any), keep their form.
func (c *utcConverter) dates(node any, target reflect.Type) any {
	kind := target.Kind()

	if kind == reflect.Pointer {
		return c.dates(node, target.Elem())
	}

	if kind == reflect.Struct {
		return c.structure(node, target)
	}

	if items, ok := node.([]any); ok && (kind == reflect.Slice || kind == reflect.Array) {
		for i := range items {
			items[i] = c.dates(items[i], target.Elem())
		}
	}

	if table, ok := node.(map[string]any); ok && kind == reflect.Map {
		for key, value := range table {
			table[key] = c.dates(value, target.Elem())
		}
	}

	return node
}

// utcTime is the date of the node as a time in UTC, or the node itself when it is not a date with no offset.
func utcTime(node any) any {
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

// structure is [utcConverter.dates] for a struct: the [time.Time] itself, or the table that holds its fields.
func (c *utcConverter) structure(node any, target reflect.Type) any {
	if target == reflect.TypeFor[time.Time]() {
		return utcTime(node)
	}

	table, ok := node.(map[string]any)
	if !ok {
		return node
	}

	for field := range target.Fields() {
		c.field(table, &field)
	}

	return table
}

// field converts the dates of the table that read into one field of the struct.
func (c *utcConverter) field(table map[string]any, field *reflect.StructField) {
	if !field.IsExported() {
		return
	}

	name, _, _ := strings.Cut(field.Tag.Get("toml"), ",")
	if name == "-" {
		return
	}

	if field.Anonymous && name == "" {
		c.dates(table, field.Type)

		return
	}

	if name == "" {
		name = field.Name
	}

	keys := tableKeys(table, name)
	if len(keys) > 1 && c.err == nil {
		// the library takes the one that comes last in the file, and the tree (a map, then a sorted text) has lost
		// that order: another key would win, and a date elsewhere in the file would change an unrelated setting
		c.err = fmt.Errorf("%w: %q", errCaseVariantKeys, keys)
	}

	for _, key := range keys {
		table[key] = c.dates(table[key], field.Type)
	}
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

// refuseUnknownSpanKeys is the error of a TOML flag file whose spanAttributes table of a flag has a key that the
// table does not have. JSON and YAML refuse such a key when they read the table; the TOML reader of the library has
// no hook for one table, so the file is read again, only for the tables of spanAttributes, as free-form mappings. The
// rest of the file stays open to keys of a later version. A file that does not mention the table is not read again.
func refuseUnknownSpanKeys(data []byte) error {
	if !bytes.Contains(bytes.ToLower(data), []byte("spanattributes")) {
		return nil
	}

	var flags map[string]struct {
		SpanAttributes map[string]any `toml:"spanAttributes"`
	}

	// the file was decoded by the same library already, so a failure here is not expected; if it comes, it is the error
	err := wrapTOML(toml.Unmarshal(data, &flags))

	for _, name := range slices.Sorted(maps.Keys(flags)) {
		for _, key := range slices.Sorted(maps.Keys(flags[name].SpanAttributes)) {
			if !strings.EqualFold(key, "requestHeaders") && !strings.EqualFold(key, "flagMetadata") {
				return errors.Join(err, fmt.Errorf("flag %q: spanAttributes: %w %q", name, spanattr.ErrUnknownKey, key))
			}
		}
	}

	return err
}
