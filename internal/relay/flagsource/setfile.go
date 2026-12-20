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

// lineRE finds the line a YAML error is about.
var lineRE = regexp.MustCompile(`line (\d+)`)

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
	// APIKeys are the keys of the clients of the flag set; with none the flag set is public.
	APIKeys []string `json:"apiKeys,omitempty" yaml:"apiKeys"`
	// Flags are the flag files of the flag set; a later file wins on a duplicate flag key.
	Flags []Entry `json:"flags,omitempty" yaml:"flags"`
	// Segments are the segments files of the flag set.
	Segments []Entry `json:"segments,omitempty" yaml:"segments"`
}

// ProblemError is a fact about the content of an object, worded for a log: it holds a line and a kind of problem, never
// a value of the object.
type ProblemError struct{ msg string }

// Error implements error.
func (e *ProblemError) Error() string { return e.msg }

// Problemf returns a [ProblemError].
func Problemf(format string, args ...any) *ProblemError {
	return &ProblemError{msg: fmt.Sprintf(format, args...)}
}

// DecodeSetFile reads a flag set file strictly: one document, no unknown field. An error holds the line and the kind of
// the problem, never the text of the file.
func DecodeSetFile(body []byte) (*SetFile, error) {
	dec := yaml.NewDecoder(bytes.NewReader(body))
	dec.KnownFields(true)

	var file SetFile

	err := yamlsafe.Decode(dec, &file)
	if err != nil {
		return nil, Problemf("not a flag set file: %s", yamlProblem(err))
	}

	var extra yaml.Node
	if yamlsafe.Decode(dec, &extra) == nil {
		return nil, Problemf("not a flag set file: more than one document")
	}

	return &file, nil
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
