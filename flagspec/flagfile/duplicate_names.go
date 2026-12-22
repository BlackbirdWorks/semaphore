package flagfile

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/pelletier/go-toml/v2"
	"github.com/pelletier/go-toml/v2/unstable"
	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/modules/core/dto"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/stringsx"
	"github.com/blackbirdworks/semaphore/pkgs/yamlsafe"
)

// maxFlag is the longest flag name, in characters, that a message repeats.
const maxFlag = 80

// maxPath is the longest field path, in characters, that a message repeats.
const maxPath = 200

// The names of the formats of a flag file; any other name is YAML.
const (
	formatJSON = "json"
	formatTOML = "toml"
)

// pairSize is the number of nodes of a YAML mapping for each entry: the key and its value.
const pairSize = 2

const smallYAMLKeySet = 8

type yamlKeySet struct {
	big   map[string]struct{}
	small [smallYAMLKeySet]string
	count int
}

// DuplicateNameError is a name that a flag file writes twice in the same object: a flag name at the top level, or a
// member inside a flag (a field, a variation, a key of the metadata, a field of a rule). The relay still loads such a
// file, and the last definition wins; the validate endpoint and the linter report it.
//
// The message holds the names and the position, never a value: names are made of one line and cut when long.
type DuplicateNameError struct {
	// Path is the flag name, then the names down to the repeated one (a list entry is its index).
	Path []string
	// Line is the line of the repeat in a YAML or TOML file, 0 when the format has no line.
	Line int
	// ByteOffset is the offset of the repeat in a JSON file, 0 when the format has no offset.
	ByteOffset int64
}

// parseProblemError is a parse failure shown on one line: the text of the YAML reader has a line for each failure.
type parseProblemError struct{ err error }

// Error implements the error interface.
func (e *DuplicateNameError) Error() string {
	where := ""

	switch {
	case e.Line > 0:
		where = fmt.Sprintf(" (repeated at line %d)", e.Line)
	case e.ByteOffset > 0:
		where = fmt.Sprintf(" (repeated at byte offset %d)", e.ByteOffset)
	}

	if len(e.Path) <= 1 {
		return "duplicate flag name, the flag is written twice" + where
	}

	cleaned := make([]string, len(e.Path))
	for i, name := range e.Path {
		cleaned[i] = stringsx.SingleLine(name)
	}

	return "duplicate name in field " + stringsx.TruncateRunes(strings.Join(cleaned, "."), maxPath) + where
}

// flagOf is the name of the flag that a path starts with, made fit for a message. A path of a repeat is never empty:
// it holds at least the name that is written twice.
func flagOf(path []string) string {
	return stringsx.TruncateRunes(stringsx.SingleLine(path[0]), maxFlag)
}

// duplicateError makes the problem of one repeated name.
func duplicateError(path []string, line int, offset int64) FlagError {
	return FlagError{
		Flag: flagOf(path),
		Err:  &DuplicateNameError{Path: path, Line: line, ByteOffset: offset},
	}
}

// DuplicateNames lists the names that a flag file writes twice, as flag errors: a flag name at the top level and a
// member name at any depth inside a flag. The file is read as ParseConfig reads it (toml, json, any other format is
// YAML). It reports nothing for a file that does not parse: the parse error says why.
//
// What is a duplicate is what each format's own reader says, so that the validator and the relay agree:
//   - JSON: encoding/json/v2 names compare equal without case, "_" and "-" ("default_rule" and "defaultRule" are the
//     same member of a flag). Only the first repeat is listed, the decoder stops there.
//   - YAML: the key as written, in the same mapping. A merge key ("<<") and an alias are not followed, so a flag that
//     overrides a member of an anchor is not a duplicate.
//   - TOML: the key as written, a table or a key defined twice. Only the first repeat is listed, the decoder stops
//     there. Names that differ by case are not reported.
func DuplicateNames(data []byte, format string) []FlagError {
	switch strings.ToLower(format) {
	case formatJSON:
		return jsonDuplicate(data)
	case formatTOML:
		return tomlDuplicate(data)
	default:
		return yamlDuplicates(data)
	}
}

func (p *parseProblemError) Error() string { return stringsx.SingleLine(p.err.Error()) }

func (p *parseProblemError) Unwrap() error { return p.err }

// ParseProblem is the part of the parse failure of a file that the duplicate names do not say: the error that
// [ParseConfig] gave, without what [DuplicateNames] already lists of it. duplicates are the ones that DuplicateNames
// found for the file. It is nil when there is no failure or the duplicates are all of it.
//   - JSON: the file decodes with a repeated name, so a failure is never about a duplicate.
//   - TOML: the reader stops at its first failure, which is the duplicate.
//   - YAML: the failures that are not a repeated key stay, one for each line.
func ParseProblem(err error, format string, duplicates []FlagError) error {
	if err == nil {
		return nil
	}

	if len(duplicates) == 0 || strings.EqualFold(format, formatJSON) {
		return &parseProblemError{err: err}
	}

	if strings.EqualFold(format, formatTOML) {
		return nil
	}

	typed, ok := errors.AsType[*yaml.TypeError](err)
	if !ok {
		return &parseProblemError{err: err}
	}

	var rest []string

	for _, msg := range typed.Errors {
		if !strings.Contains(msg, "already defined at line") {
			rest = append(rest, msg)
		}
	}

	if len(rest) == 0 {
		return nil
	}

	cause := dto.DecodeFlagsError(&yaml.TypeError{Errors: rest})

	return &parseProblemError{err: fmt.Errorf("could not parse file (yaml): %w", cause)}
}

// jsonDuplicate reads the file as the loader does, typed, and refuses a repeated name: the decoder compares the names
// of a member with its own rules, so the answer is the one of the decoder, and its error has the pointer and offset.
func jsonDuplicate(data []byte) []FlagError {
	// a file that is not JSON is reported by its syntax error, even if a name is repeated before it
	if !jsonkit.Valid(data) {
		return nil
	}

	var flags map[string]dto.DTO

	err := json.Unmarshal(data, &flags, jsonkit.Lenient(), jsontext.AllowDuplicateNames(false))
	if !errors.Is(err, jsontext.ErrDuplicateName) {
		return nil
	}

	syntax, ok := errors.AsType[*jsontext.SyntacticError](err)
	if !ok {
		return nil
	}

	var path []string
	for token := range syntax.JSONPointer.Tokens() {
		path = append(path, token)
	}

	return []FlagError{duplicateError(path, 0, syntax.ByteOffset)}
}

// yamlDuplicates walks the node tree of the file, which the YAML reader builds without refusing a repeated key.
func yamlDuplicates(data []byte) []FlagError {
	var doc yaml.Node

	err := yamlsafe.Unmarshal(data, &doc)
	if err != nil || len(doc.Content) == 0 {
		return nil
	}

	return yamlWalk(doc.Content[0], nil, nil)
}

// yamlWalk lists the repeated keys under node. path is one buffer for the whole walk: a name is pushed before the
// walk of what it holds and popped after, and the path of an error is a copy of it.
func yamlWalk(node *yaml.Node, path []string, out []FlagError) []FlagError {
	switch node.Kind {
	case yaml.SequenceNode:
		for i, item := range node.Content {
			out = yamlWalk(item, append(path, strconv.Itoa(i)), out)
		}
	case yaml.MappingNode:
		var seen yamlKeySet

		for i := 0; i+1 < len(node.Content); i += pairSize {
			key, value := node.Content[i], node.Content[i+1]
			if key.Kind != yaml.ScalarNode || (key.ShortTag() == "!!merge" && key.Value == "<<") {
				continue
			}

			path = append(path, key.Value)

			// the YAML reader compares the text of the keys, not their tags: 1 and "1" are the same key. The keys that
			// are null (~, null) are not compared as one: the reader takes them as they are written
			if seen.add(key.Value) {
				out = append(out, duplicateError(slices.Clone(path), key.Line, 0))
			}

			out = yamlWalk(value, path, out)
			path = path[:len(path)-1]
		}
	case yaml.DocumentNode, yaml.ScalarNode, yaml.AliasNode:
	}

	return out
}

// add records id and reports whether it was already present.
func (s *yamlKeySet) add(id string) bool {
	if s.big != nil {
		_, dup := s.big[id]
		s.big[id] = struct{}{}

		return dup
	}

	switch {
	case slices.Contains(s.small[:s.count], id):
		return true
	case s.count < smallYAMLKeySet:
		s.small[s.count] = id
		s.count++

		return false
	default:
		s.big = make(map[string]struct{}, smallYAMLKeySet*pairSize)
		for _, held := range s.small[:s.count] {
			s.big[held] = struct{}{}
		}

		s.big[id] = struct{}{}

		return false
	}
}

// tomlDuplicate lets the TOML reader refuse a name defined twice: its error has the line of the repeat. The path is
// found by the parser of the same library, which does not check the names: the table header before the line, then
// the key of the line.
func tomlDuplicate(data []byte) []FlagError {
	var out map[string]any

	err := toml.Unmarshal(data, &out)

	decodeErr, ok := errors.AsType[*toml.DecodeError](err)
	if !ok {
		return nil
	}

	// go-toml reports a repeated name as a [toml.DecodeError] with a message and no kind, sentinel or wrapped error,
	// so the message (the only signal as of v2.4) tells it from every other decode failure.
	message := decodeErr.Error()
	if !strings.Contains(message, "already defined") && !strings.Contains(message, "already exists") {
		return nil
	}

	row, _ := decodeErr.Position()

	return []FlagError{duplicateError(tomlPath(data, row, decodeErr.Key()), row, 0)}
}

// tomlPath is the full key of the expression on the given line, or fallback when no expression starts there.
func tomlPath(data []byte, line int, fallback toml.Key) []string {
	var (
		parser unstable.Parser
		table  []string
	)

	parser.Reset(data)

	for parser.NextExpression() {
		expr := parser.Expression()

		var key []string

		keys := expr.Key()
		first := 0

		for keys.Next() {
			part := keys.Node()
			if first == 0 {
				first = parser.Shape(part.Raw).Start.Line
			}

			key = append(key, string(part.Data))
		}

		if expr.Kind == unstable.Table || expr.Kind == unstable.ArrayTable {
			table = key
		} else {
			key = append(slices.Clone(table), key...)
		}

		if first == line {
			if nested := inlineDuplicate(expr.Value(), key); nested != nil {
				return nested
			}

			return key
		}
	}

	return slices.Clone(fallback)
}

// inlineDuplicate is the path of the first key that an inline table writes twice, below the path of the table, or nil.
// The TOML reader reports such a repeat at the line and key of the whole expression.
func inlineDuplicate(value *unstable.Node, path []string) []string {
	if value == nil {
		return nil
	}

	// an array of inline tables: the repeat is in one of them, whose path is the one of the array
	if value.Kind == unstable.Array {
		items := value.Children()
		for items.Next() {
			if nested := inlineDuplicate(items.Node(), path); nested != nil {
				return nested
			}
		}

		return nil
	}

	if value.Kind != unstable.InlineTable {
		return nil
	}

	seen := map[string]bool{}
	children := value.Children()

	for children.Next() {
		child := children.Node()

		var name []string

		keys := child.Key()
		for keys.Next() {
			name = append(name, string(keys.Node().Data))
		}

		here := append(slices.Clone(path), name...)

		id := strings.Join(name, "\x00")
		if seen[id] {
			return here
		}

		seen[id] = true

		if nested := inlineDuplicate(child.Value(), here); nested != nil {
			return nested
		}
	}

	return nil
}
