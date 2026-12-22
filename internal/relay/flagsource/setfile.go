package flagsource

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"path"
	"regexp"
	"strings"

	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/pkgs/yamlsafe"
)

// KindSetFile is the kind that [FormatOf] takes for a flag set file.
const KindSetFile = "setFile"

// maxAliasDepth caps YAML alias dereferencing when inspecting apiKeys.
const (
	maxAliasDepth = 32
	yamlNullTag   = "!!null"
)

// lineRE finds the line a YAML error is about.
var lineRE = regexp.MustCompile(`line (\d+)`)

// ErrInvalidAPIKeys is wrapped by a [ProblemError] when a flag set file's apiKeys list has a null, empty or non-string
// entry.
var ErrInvalidAPIKeys = errors.New("invalid apiKeys")

// Entry is one line of the flags or segments list of a flag set file: one object (Key) or every object below a
// directory (Prefix). Exactly one of Key and Prefix is set.
type Entry struct {
	// Connection is the name of a connection of the bootstrap file; empty means the connection of the flag set file.
	Connection string `json:"connection,omitempty" yaml:"connection"`
	// Key is the key of one object (a file name below the root of the connection).
	Key string `json:"key,omitempty" yaml:"key"`
	// Prefix names a directory: every object below it is used.
	Prefix string `json:"prefix,omitempty" yaml:"prefix"`
}

// SetFile is the document of a flag set file: one flag set, by the keys of the flag files and segments files it is
// made of.
type SetFile struct {
	// Name is the name of the flag set; it defaults to the file name without its extension.
	Name string `json:"name,omitempty" yaml:"name"`
	// APIKeys are the keys of the clients of the flag set. Required unless public is true.
	APIKeys []string `json:"apiKeys,omitempty" yaml:"apiKeys"`
	// Flags are the flag files of the flag set; a later file wins on a duplicate flag key.
	Flags []Entry `json:"flags,omitempty" yaml:"flags"`
	// Segments are the segments files of the flag set.
	Segments []Entry `json:"segments,omitempty" yaml:"segments"`
	// Public allows serving the flag set without an API key. Cannot be combined with apiKeys.
	Public bool `json:"public,omitempty" yaml:"public"`
}

// ProblemError is a fact about the content of an object, worded for a log: it holds a line and a kind of problem, never
// a value of the object.
type ProblemError struct {
	err error
	msg string
}

type rawSetFile struct {
	Name     string        `yaml:"name"`
	APIKeys  strictAPIKeys `yaml:"apiKeys"`
	Flags    []Entry       `yaml:"flags"`
	Segments []Entry       `yaml:"segments"`
	Public   strictBool    `yaml:"public"`
}

// strictBool accepts only YAML booleans (and null as false), refusing coerced scalars such as "yes" or 1.
type strictBool bool

// strictAPIKeys rejects null, non-string and exact empty-string entries without dropping them or echoing their values.
// Whitespace-only keys are checked by the caller because the bootstrap default set preserves non-empty key strings.
type strictAPIKeys []string

// Error implements error.
func (e *ProblemError) Error() string { return e.msg }

// Unwrap returns the sentinel error wrapped by this problem, if any.
func (e *ProblemError) Unwrap() error { return e.err }

// Problemf returns a [ProblemError].
func Problemf(format string, args ...any) *ProblemError {
	return &ProblemError{msg: fmt.Sprintf(format, args...)}
}

func invalidKeysProblem(line int, reason string) *ProblemError {
	if line > 0 {
		return &ProblemError{
			err: ErrInvalidAPIKeys,
			msg: fmt.Sprintf("not a flag set file: line %d: %s", line, reason),
		}
	}

	return &ProblemError{
		err: ErrInvalidAPIKeys,
		msg: "not a flag set file: " + reason,
	}
}

func wrongTypeProblem(line int) *ProblemError {
	if line > 0 {
		return Problemf("not a flag set file: line %d: wrong type", line)
	}

	return Problemf("not a flag set file: wrong type")
}

func isNullNode(node *yaml.Node) bool {
	return node == nil || (node.Kind == yaml.ScalarNode && node.Tag == yamlNullTag)
}

func (b *strictBool) UnmarshalYAML(value *yaml.Node) error {
	node, ok := resolveAlias(value)
	if !ok {
		return wrongTypeProblem(value.Line)
	}

	if isNullNode(node) {
		*b = false

		return nil
	}

	if node.Kind != yaml.ScalarNode || node.Tag != "!!bool" {
		return wrongTypeProblem(value.Line)
	}

	var out bool

	err := node.Decode(&out)
	if err != nil {
		return wrongTypeProblem(value.Line)
	}

	*b = strictBool(out)

	return nil
}

func resolveAlias(node *yaml.Node) (*yaml.Node, bool) {
	for depth := range maxAliasDepth {
		if node == nil || node.Kind != yaml.AliasNode {
			return node, true
		}

		node = node.Alias
		_ = depth
	}

	return nil, false
}

func decodeAPIKeyEntry(item *yaml.Node) (string, error) {
	line := 0
	if item != nil {
		line = item.Line
	}

	resolved, ok := resolveAlias(item)
	if !ok {
		return "", invalidKeysProblem(line, "apiKeys entries must be strings")
	}

	switch {
	case isNullNode(resolved):
		return "", invalidKeysProblem(line, "apiKeys must not contain a null entry")
	case resolved.Kind != yaml.ScalarNode || resolved.Tag != "!!str":
		return "", invalidKeysProblem(line, "apiKeys entries must be strings")
	case resolved.Value == "":
		return "", invalidKeysProblem(line, "apiKeys must not contain an empty key")
	}

	return resolved.Value, nil
}

func (s *strictAPIKeys) UnmarshalYAML(value *yaml.Node) error {
	node, ok := resolveAlias(value)
	if !ok {
		return invalidKeysProblem(value.Line, "apiKeys must not contain a deep alias")
	}

	if isNullNode(node) {
		*s = nil

		return nil
	}

	if node.Kind != yaml.SequenceNode {
		return wrongTypeProblem(value.Line)
	}

	keys := make([]string, 0, len(node.Content))

	for _, item := range node.Content {
		key, err := decodeAPIKeyEntry(item)
		if err != nil {
			return err
		}

		keys = append(keys, key)
	}

	if len(keys) == 0 {
		*s = nil

		return nil
	}

	*s = keys

	return nil
}

// DecodeSetFile reads a flag set file strictly: one document, no unknown field. An error holds the line and the kind of
// the problem, never the text of the file.
func DecodeSetFile(body []byte) (*SetFile, error) {
	dec := yaml.NewDecoder(bytes.NewReader(body))
	dec.KnownFields(true)

	var raw rawSetFile

	err := yamlsafe.Decode(dec, &raw)
	if err != nil {
		if prob, ok := errors.AsType[*ProblemError](err); ok {
			return nil, prob
		}

		return nil, Problemf("not a flag set file: %s", yamlProblem(err))
	}

	var extra yaml.Node
	if yamlsafe.Decode(dec, &extra) == nil {
		return nil, Problemf("not a flag set file: more than one document")
	}

	return &SetFile{
		Name:     raw.Name,
		APIKeys:  []string(raw.APIKeys),
		Flags:    raw.Flags,
		Segments: raw.Segments,
		Public:   bool(raw.Public),
	}, nil
}

// yamlProblem is the kind and the first line of the problem of a YAML error, without any text of the document.
func yamlProblem(err error) string {
	text := err.Error()

	kind := "syntax error"

	switch {
	case strings.Contains(text, "not found in type"):
		kind = "unknown field"
	case strings.Contains(text, "cannot unmarshal"):
		kind = "wrong type"
	case errors.Is(err, io.EOF):
		return "the file is empty"
	}

	if match := lineRE.FindStringSubmatch(text); match != nil {
		return "line " + match[1] + ": " + kind
	}

	return kind
}

// FormatOf maps a key to a format by its extension, and reports whether the extension is one the kind reads: flag set
// files and segments files are yaml or json, flag files may be toml too.
func FormatOf(key, kind string) (string, bool) {
	switch strings.ToLower(path.Ext(key)) {
	case ".yaml", ".yml":
		return flagspec.FormatYAML, true
	case ".json":
		return flagspec.FormatJSON, true
	case ".toml":
		return flagspec.FormatTOML, kind == flagspec.KindFlags
	}

	return "", false
}
