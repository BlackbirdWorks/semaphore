package flagspec

import (
	"bytes"
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"gopkg.in/yaml.v3"
)

const (
	tagStr       = "!!str"
	tagInt       = "!!int"
	tagFloat     = "!!float"
	tagBool      = "!!bool"
	tagNull      = "!!null"
	tagTimestamp = "!!timestamp"
	tagMerge     = "!!merge"
	tagMap       = "!!map"
	tagSeq       = "!!seq"
)

// encoder turns Go values into a yaml.Node tree, which the YAML writer prints: struct fields in declaration order,
// nil and empty lists kept apart, strings that need it double quoted. It handles the types of the documents that
// the relay writes (the Document and the flag-set document): structs, pointers, lists, strings, integers and times.
type encoder struct{}

func (e encoder) encode(path string, value reflect.Value) (*yaml.Node, error) {
	if !value.IsValid() {
		return nullNode(), nil
	}

	switch value.Kind() { //nolint:exhaustive // the remaining kinds are scalars handled by encodeScalar
	case reflect.Pointer:
		if value.IsNil() {
			return nullNode(), nil
		}

		return e.encode(path, value.Elem())
	case reflect.Struct:
		if when, ok := reflect.TypeAssert[time.Time](value); ok {
			return scalarNode(tagTimestamp, when.UTC().Format(time.RFC3339Nano), 0), nil
		}

		if when, ok := reflect.TypeAssert[UTCTime](value); ok {
			return scalarNode(tagTimestamp, when.UTC().Format(time.RFC3339Nano), 0), nil
		}

		return e.encodeStruct(path, value)
	case reflect.Slice:
		return e.encodeSeq(path, value)
	default:
		return e.encodeScalar(path, value)
	}
}

func (e encoder) encodeStruct(path string, value reflect.Value) (*yaml.Node, error) {
	const pairLen = 2

	node := &yaml.Node{
		Kind:    yaml.MappingNode,
		Tag:     tagMap,
		Content: make([]*yaml.Node, 0, pairLen*value.NumField()),
	}

	for i := range value.NumField() {
		field := value.Type().Field(i)
		name, opts, _ := strings.Cut(field.Tag.Get("yaml"), ",")

		if !field.IsExported() || name == "-" {
			continue
		}

		// a field with no name would be written under an empty key: a new field must say its yaml name
		if name == "" {
			return nil, fmt.Errorf(
				"%w: %s: field %s has no yaml name", ErrUnsupportedValue, pathOrRoot(path), field.Name,
			)
		}

		fieldValue := value.Field(i)
		if strings.Contains(opts, "omitempty") && omitted(fieldValue) {
			continue
		}

		child, err := e.encode(joinPath(path, name), fieldValue)
		if err != nil {
			return nil, err
		}

		node.Content = append(node.Content, stringNode(name), child)
	}

	return node, nil
}

// omitted reports whether an omitempty field is left out: nil pointers and slices, and zero scalars. An empty but
// non-nil slice is written.
func omitted(value reflect.Value) bool {
	switch value.Kind() { //nolint:exhaustive // the remaining kinds are never omitted
	case reflect.Pointer, reflect.Slice:
		return value.IsNil()
	case reflect.String, reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return value.IsZero()
	default:
		return false
	}
}

func (e encoder) encodeSeq(path string, value reflect.Value) (*yaml.Node, error) {
	node := &yaml.Node{
		Kind:    yaml.SequenceNode,
		Tag:     tagSeq,
		Content: make([]*yaml.Node, 0, value.Len()),
	}

	for i := range value.Len() {
		child, err := e.encode(path+"["+strconv.Itoa(i)+"]", value.Index(i))
		if err != nil {
			return nil, err
		}

		node.Content = append(node.Content, child)
	}

	return node, nil
}

func (encoder) encodeScalar(path string, value reflect.Value) (*yaml.Node, error) {
	switch value.Kind() { //nolint:exhaustive // other kinds are rejected below
	case reflect.String:
		text := value.String()
		if !utf8.ValidString(text) {
			return nil, fmt.Errorf("%w: %s: a string is not valid UTF-8", ErrUnsupportedValue, pathOrRoot(path))
		}

		return stringNode(text), nil
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return scalarNode(tagInt, strconv.FormatInt(value.Int(), 10), 0), nil
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return scalarNode(tagInt, strconv.FormatUint(value.Uint(), 10), 0), nil
	default:
		return nil, fmt.Errorf("%w: %s: type %s", ErrUnsupportedValue, pathOrRoot(path), value.Type())
	}
}

func pathOrRoot(path string) string {
	if path == "" {
		return "document"
	}

	return path
}

func nullNode() *yaml.Node { return scalarNode(tagNull, "null", 0) }

func scalarNode(tag, value string, style yaml.Style) *yaml.Node {
	return &yaml.Node{Kind: yaml.ScalarNode, Tag: tag, Value: value, Style: style}
}

// stringNode is a string scalar, double quoted when a plain scalar could be read back as something else or
// could be altered by a YAML emitter or reader.
func stringNode(text string) *yaml.Node {
	style := yaml.Style(0)
	if needsQuotes(text) {
		style = yaml.DoubleQuotedStyle
	}

	return scalarNode(tagStr, text, style)
}

// needsQuotes reports whether a string must be double quoted: it is empty, could resolve to a bool, null, number
// or timestamp under YAML 1.1 or 1.2, has an edge space, or has a control, separator or other unprintable
// character (a newline, a tab, ...). A quoted string is always safe, so the test is wide.
func needsQuotes(text string) bool {
	if text == "" || ambiguous(text) {
		return true
	}

	first, _ := utf8.DecodeRuneInString(text)
	last, _ := utf8.DecodeLastRuneInString(text)

	if unicode.IsSpace(first) || unicode.IsSpace(last) {
		return true
	}

	for _, char := range text {
		if !unicode.IsPrint(char) || char == 0x2028 || char == 0x2029 || char == 0xFEFF {
			return true
		}
	}

	return false
}

// ambiguous reports whether a plain scalar could be read as a bool, null, number, timestamp or special token.
func ambiguous(text string) bool {
	const maxKeywordLen = 5

	if len(text) <= maxKeywordLen {
		switch strings.ToLower(text) {
		case "y", "yes", "n", "no", "on", "off", "true", "false", "null", "~", "<<", "=",
			".nan", ".inf", "+.inf", "-.inf":
			return true
		}
	}

	first := text[0]
	if first >= '0' && first <= '9' {
		return true
	}

	if (first == '+' || first == '-' || first == '.') && len(text) > 1 {
		second := text[1]

		return second >= '0' && second <= '9' || second == '.'
	}

	return false
}

func writeYAML(root *yaml.Node) ([]byte, error) {
	var buf bytes.Buffer

	enc := yaml.NewEncoder(&buf)
	enc.SetIndent(yamlIndent)

	err := enc.Encode(root)
	if err != nil {
		return nil, fmt.Errorf("flagspec: encode yaml: %w", err)
	}

	err = enc.Close()
	if err != nil {
		return nil, fmt.Errorf("flagspec: encode yaml: %w", err)
	}

	return buf.Bytes(), nil
}
