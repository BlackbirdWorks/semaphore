package flagcheck

import (
	"fmt"
	"reflect"
	"strconv"
	"strings"

	"github.com/pelletier/go-toml/v2/unstable"

	"github.com/blackbirdworks/semaphore/modules/core/dto"
	"github.com/blackbirdworks/semaphore/pkgs/stringsx"
)

// CaseVariantKeyError is the error of a TOML flag file that has, in one flag, two keys that the decoder reads into the
// same field and that differ only in case (percentage and Percentage, say). TOML is case-sensitive, but the decoder
// matches a key to a field in any case, so one of the two keys would win silently. It names the flag and both spellings
// of the key, never a value.
type CaseVariantKeyError struct {
	// Flag is the key of the flag, First and Second are the two spellings, in the order of the file.
	Flag, First, Second string
}

// Error implements error: the flag and both spellings, each cut and quoted, so that a key with spaces or control
// characters is unambiguous and the text is one line.
func (e *CaseVariantKeyError) Error() string {
	return fmt.Sprintf("flag %s: the keys %s and %s name the same field and differ only in case",
		quoted(e.Flag), quoted(e.First), quoted(e.Second))
}

// quoted is the key cut at [maxKey] characters and quoted: control characters are escaped.
func quoted(key string) string { return strconv.Quote(stringsx.TruncateRunes(key, maxKey)) }

// Is reports a match with ErrInvalid.
func (*CaseVariantKeyError) Is(target error) bool { return target == ErrInvalid }

// CheckTOMLKeys reads the keys of a TOML flag file and refuses a file in which one flag has two keys for the same
// field that differ only in case. The names that the author gives (the flags, the variations, the keys of the metadata,
// the attributes of the context) may differ in case freely: only a key that the decoder maps to a field of the flag
// definition is compared. The known fields are those of the definition (see [dto.DTO]) by their toml tags. A file that
// does not parse is not this check's to judge: it returns nil, and the decoder reports the file.
func CheckTOMLKeys(body []byte) error {
	walk := &keyWalk{seen: map[string]string{}, arrays: map[string]int{}, fields: map[reflect.Type][]knownField{}}

	// the keys before any header are in the root table: a map of flags
	var parser unstable.Parser

	table := tablePath{typ: reflect.TypeFor[map[string]dto.DTO]()}

	parser.Reset(body)

	for parser.NextExpression() {
		expr := parser.Expression()

		table = walk.expression(expr, table)

		if walk.err != nil {
			return walk.err
		}
	}

	return nil
}

// knownField is a field of a type that the decoder reads: its name by its toml tag (or the name of the field) and its
// type.
type knownField struct {
	typ  reflect.Type
	name string
}

// tablePath is where the keys that follow a table header are: the type that the header reached, and the identity of the
// table (the fields as the type names them, the keys of a map as the file spells them, the position of an element of
// an array of tables).
type tablePath struct {
	typ  reflect.Type
	id   string
	flag string
}

// keyWalk is the state of one reading of a file.
type keyWalk struct {
	err *CaseVariantKeyError
	// seen is the first spelling of each field of each table, by the identity of the table and the field.
	seen map[string]string
	// arrays counts the elements of each array of tables that the headers opened, by the identity of the array.
	arrays map[string]int
	fields map[reflect.Type][]knownField
}

// expression reads one expression of the file and gives the table that the next one is in.
func (w *keyWalk) expression(expr *unstable.Node, table tablePath) tablePath {
	if expr.Kind == unstable.Table || expr.Kind == unstable.ArrayTable {
		return w.header(expr, expr.Kind == unstable.ArrayTable)
	}

	if expr.Kind == unstable.KeyValue {
		w.keyValue(expr, table)
	}

	return table
}

// header resolves the keys of a table header; an array header opens a new element of its array.
func (w *keyWalk) header(expr *unstable.Node, array bool) tablePath {
	cur := tablePath{typ: reflect.TypeFor[map[string]dto.DTO]()}

	it := expr.Key()
	for it.Next() {
		cur = w.step(cur, string(it.Node().Data))
	}

	if array {
		cur = w.element(cur, true)
	}

	return cur
}

// keyValue resolves the key of an assignment from the table that holds it, then the keys of its value when it is an
// inline table (or an array of them).
func (w *keyWalk) keyValue(expr *unstable.Node, table tablePath) {
	cur := table

	it := expr.Key()
	for it.Next() {
		cur = w.step(cur, string(it.Node().Data))
	}

	w.value(expr.Value(), cur)
}

// value reads the inline tables inside a value that is assigned at cur.
func (w *keyWalk) value(node *unstable.Node, cur tablePath) {
	children := node.Children()

	if node.Kind == unstable.InlineTable {
		cur = w.element(cur, false)

		for children.Next() {
			w.keyValue(children.Node(), cur)
		}

		return
	}

	if node.Kind != unstable.Array {
		return
	}

	for pos := 0; children.Next(); pos++ {
		inner := tablePath{typ: cur.typ, id: cur.id + "#" + strconv.Itoa(pos), flag: cur.flag}
		w.value(children.Node(), inner)
	}
}

// element enters the element type of an array at cur. A header of an array of tables opens the next element; an
// element met on the way (a header of a table inside the last element) is the last one opened.
func (w *keyWalk) element(cur tablePath, open bool) tablePath {
	typ := deref(cur.typ)
	if typ == nil || typ.Kind() != reflect.Slice {
		return cur
	}

	if open {
		w.arrays[cur.id]++
	}

	return tablePath{typ: typ.Elem(), id: cur.id + "#" + strconv.Itoa(w.arrays[cur.id]), flag: cur.flag}
}

// step follows one key from cur and records the spelling when the key names a field of a struct.
func (w *keyWalk) step(cur tablePath, key string) tablePath {
	typ := deref(cur.typ)
	if typ != nil && typ.Kind() == reflect.Slice {
		cur = w.element(cur, false)
		typ = deref(cur.typ)
	}

	if typ == nil {
		return tablePath{}
	}

	flag := cur.flag
	if flag == "" {
		flag = key
	}

	if typ.Kind() == reflect.Map {
		return tablePath{typ: typ.Elem(), id: cur.id + "/" + key, flag: flag}
	}

	if typ.Kind() != reflect.Struct {
		return tablePath{}
	}

	field, ok := w.fieldOf(typ, key)
	if !ok {
		return tablePath{}
	}

	w.note(cur.id+"/"+field.name, key, flag)

	return tablePath{typ: field.typ, id: cur.id + "/" + field.name, flag: flag}
}

// note records the spelling of a field of a table, and keeps the first pair of spellings that differ.
func (w *keyWalk) note(where, key, flag string) {
	first, ok := w.seen[where]
	if !ok {
		w.seen[where] = key

		return
	}

	if first != key && w.err == nil {
		w.err = &CaseVariantKeyError{Flag: flag, First: first, Second: key}
	}
}

// fieldOf finds the field that the decoder reads the key into: the exact name first, then the name in any case.
func (w *keyWalk) fieldOf(typ reflect.Type, key string) (knownField, bool) {
	list, ok := w.fields[typ]
	if !ok {
		list = fieldsOf(typ)
		w.fields[typ] = list
	}

	for _, field := range list {
		if field.name == key {
			return field, true
		}
	}

	for _, field := range list {
		if strings.EqualFold(field.name, key) {
			return field, true
		}
	}

	return knownField{}, false
}

// fieldsOf lists the fields of a struct that the decoder reads, with the name of the toml tag (or of the field), the
// fields of an embedded struct as its own.
func fieldsOf(typ reflect.Type) []knownField {
	var out []knownField

	for field := range typ.Fields() {
		tag, _, _ := strings.Cut(field.Tag.Get("toml"), ",")
		if tag == "-" {
			continue
		}

		if field.Anonymous && tag == "" && deref(field.Type) != nil && deref(field.Type).Kind() == reflect.Struct {
			out = append(out, fieldsOf(deref(field.Type))...)

			continue
		}

		if !field.IsExported() {
			continue
		}

		if tag == "" {
			tag = field.Name
		}

		out = append(out, knownField{name: tag, typ: field.Type})
	}

	return out
}

// deref is the type behind pointers; nil for no type.
func deref(typ reflect.Type) reflect.Type {
	for typ != nil && typ.Kind() == reflect.Pointer {
		typ = typ.Elem()
	}

	return typ
}
