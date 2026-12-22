package dto

import (
	"bytes"
	"errors"
	"maps"
	"slices"
	"strings"

	"github.com/pelletier/go-toml/v2"
	"github.com/pelletier/go-toml/v2/unstable"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/modules/core/dto/internal/tomlgroups"
	"github.com/blackbirdworks/semaphore/pkgs/spanattr"
)

// unmarshalTOML decodes a TOML flag file into its flags. The date fields are [flagspec.UTCTime], which read their own
// TOML value (a date, a date-time with or without an offset, or a string) through the unmarshaler interface of the
// library: a date with no offset is UTC, on every server, and the library never reads a date in the zone of the machine
// for them. A time of day is not a date. A date elsewhere (a variation of type any) keeps the form the library gives.
//
// The library looks a table up among all the tables that it has read before, by a scan of the siblings: a file of n
// flags, one table each, costs n squared steps. A file that is made of top-level tables, each flag in a run of its own,
// is therefore decoded in groups of [tomlGroupTables] flags, which cost n times the size of a group. The flags of a
// group are the same as those of the whole file, since no two groups share a name. A file that does not fit this
// shape, or a group that does not decode, is decoded whole, so that every error is the one of the whole file, with its
// own positions.
func unmarshalTOML(data []byte) (map[string]DTO, error) {
	groups := tomlgroups.Cut(data, tomlGroupTables)
	if len(groups) > 1 {
		merged, ok := decodeTOMLGroups(groups)
		if ok {
			return merged, nil
		}
	}

	flags, err := decodeTOML(data)

	return flags, wrapTOML(data, err)
}

// decodeTOML decodes the text of a TOML flag file, or of a part of it, into its flags.
func decodeTOML(data []byte) (map[string]DTO, error) {
	var out map[string]DTO

	dec := toml.NewDecoder(bytes.NewReader(data))
	dec.EnableUnmarshalerInterface()

	err := dec.Decode(&out)
	if err != nil {
		return out, decodeError{err}
	}

	return out, nil
}

// decodeTOMLGroups decodes each group and puts their flags together. It reports false when a group does not decode.
func decodeTOMLGroups(groups [][]byte) (map[string]DTO, bool) {
	merged := make(map[string]DTO)

	for _, group := range groups {
		part, err := decodeTOML(group)
		if err != nil {
			return nil, false
		}

		maps.Copy(merged, part)
	}

	return merged, true
}

// tomlGroupTables is the number of flags that one group of the decoding of a TOML file holds.
const tomlGroupTables = 64

// wrapTOML is err, which the decoder of the library gave for data, with its message and its type kept (and the flag
// key).
// A value that is not read names its flag, as a JSON file does. The flag is the one whose table holds the line of the
// failure, not the key of the failure: the library gives a key written twice in a table without the table
// ([a] then version twice gives "version"). A failure with no key (a syntax error) names no flag.
func wrapTOML(data []byte, err error) error {
	if err == nil {
		return nil
	}

	dateErr, isDate := errors.AsType[*flagspec.TOMLDateError](err)
	if isDate {
		if flag, ok := tomlDateFlag(data, dateErr.Raw); ok {
			return NamedFlagError(flag, err)
		}

		return err
	}

	decodeErr, isDecode := errors.AsType[*toml.DecodeError](err)
	if isDecode && len(decodeErr.Key()) > 0 {
		row, _ := decodeErr.Position()

		if flag, ok := tomlFlagAt(data, row); ok {
			return NamedFlagError(flag, err)
		}
	}

	return err
}

// tomlFlagAt is the key of the flag that holds the line of a TOML file.
func tomlFlagAt(data []byte, row int) (string, bool) {
	var scanner tomlLineScanner
	scanner.parser.Reset(data)

	return scanner.flagAt(row)
}

// tomlDateFlag is the flag that holds the value that is written as raw, when one flag does: the library gives no
// position for the value, so the text is looked for in the file (in tables, inline tables and arrays alike). Two flags
// that write the same text make the place unknown, and no flag is named rather than a wrong one.
func tomlDateFlag(data []byte, raw string) (string, bool) {
	if raw == "" {
		return "", false
	}

	needle := []byte(raw)
	cursor := tomlLineScanner{}
	cursor.parser.Reset(data)

	var (
		first string
		prev  int
		line  = 1
	)

	for from := 0; from < len(data); {
		found := bytes.Index(data[from:], needle)
		if found < 0 {
			break
		}

		start := from + found
		from = start + len(raw)
		line += bytes.Count(data[prev:start], []byte("\n"))
		prev = start

		flag, ok := cursor.flagAt(line)
		if !ok {
			return "", false
		}

		if first == "" {
			first = flag

			continue
		}

		if flag != first {
			return "", false
		}
	}

	if first == "" {
		return "", false
	}

	return first, true
}

// tomlLineScanner tracks the flag owning each monotonically increasing line number in a single pass.
type tomlLineScanner struct {
	flag      string
	nextFlag  string
	parser    unstable.Parser
	nextLine  int
	isIn      bool
	found     bool
	nextValid bool
	done      bool
}

func (s *tomlLineScanner) flagAt(row int) (string, bool) {
	for !s.done {
		if s.nextValid {
			if s.nextLine > row {
				break
			}

			s.flag, s.found = s.nextFlag, true
			s.nextValid = false
		}

		if !s.parser.NextExpression() {
			s.done = true

			break
		}

		expr := s.parser.Expression()
		keys := expr.Key()

		if !keys.Next() {
			continue
		}

		first := keys.Node()
		exprLine := s.parser.Shape(first.Raw).Start.Line

		var candidate string

		switch {
		case expr.Kind == unstable.Table || expr.Kind == unstable.ArrayTable:
			s.isIn = true
			candidate = string(first.Data)
		case expr.Kind == unstable.KeyValue && !s.isIn:
			candidate = string(first.Data)
		default:
			continue
		}

		if exprLine > row {
			s.nextLine, s.nextFlag, s.nextValid = exprLine, candidate, true

			break
		}

		s.flag, s.found = candidate, true
	}

	return s.flag, s.found
}

// UnknownSpanKeys lists the keys of the spanAttributes block of a flag in a TOML flag file that the block does not
// have, as paths such as "flag.spanAttributes.key" (the flag name, the block, the key as written), sorted and without
// duplicates. The reader of the library ignores such a key without a word and reports no unknown field, so the file
// is walked for them here, with the parser that [hasLocalDate] uses: tables, dotted keys, inline tables and keys
// written with escapes are all read the way the library reads them. A key is known when it has the letters of a
// known key in any case, as the library reads it into the field. No value is read. A file that cannot be parsed gives
// the keys found before the fault; its error comes from the decode of the file.
func UnknownSpanKeys(data []byte) []string {
	var (
		parser unstable.Parser
		table  []string
		found  = map[string]struct{}{}
	)

	parser.Reset(data)

	for parser.NextExpression() {
		expr := parser.Expression()

		if expr.Kind == unstable.KeyValue {
			noteSpanKeys(expr, table, found)

			continue
		}

		if expr.Kind == unstable.Table || expr.Kind == unstable.ArrayTable {
			table = tomlKeyParts(expr)
			noteSpanKey(table, found)
		}
	}

	return slices.Sorted(maps.Keys(found))
}

// tomlKeyParts are the parts of the key of a table header or of a key-value, with their escapes read.
func tomlKeyParts(node *unstable.Node) []string {
	var parts []string

	keys := node.Key()
	for keys.Next() {
		parts = append(parts, string(keys.Node().Data))
	}

	return parts
}

// noteSpanKeys notes the key of a key-value under the table, and those of the inline table that it has as value.
func noteSpanKeys(pair *unstable.Node, table []string, found map[string]struct{}) {
	path := slices.Concat(table, tomlKeyParts(pair))
	noteSpanKey(path, found)

	value := pair.Value()
	if value == nil || value.Kind != unstable.InlineTable {
		return
	}

	children := value.Children()
	for children.Next() {
		noteSpanKeys(children.Node(), path, found)
	}
}

// noteSpanKey notes the path flag, spanAttributes, key when the key is not one of the block.
func noteSpanKey(path []string, found map[string]struct{}) {
	const blockDepth = 3

	if len(path) < blockDepth || !strings.EqualFold(path[1], spanAttributesKey) {
		return
	}

	known := spanattr.Keys()
	if slices.ContainsFunc(known, func(name string) bool { return strings.EqualFold(name, path[2]) }) {
		return
	}

	found[path[0]+"."+spanAttributesKey+"."+path[2]] = struct{}{}
}

// spanAttributesKey is the key of the block of a flag, as the flag file writes it.
const spanAttributesKey = "spanAttributes"
