package dto

import (
	"bytes"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"strings"

	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/stringsx"
	"github.com/blackbirdworks/semaphore/pkgs/yamlsafe"
)

// maxFlagKey is the number of characters of a flag key that an error repeats.
const (
	maxFlagKey            = 64
	minYAMLAliasSteps     = 5_000_000
	yamlAliasStepsPerByte = 50
	maxYAMLAliasStepsCap  = 25_000_000
	maxYAMLDecodeDepth    = 200
)

var (
	// errTrailingData is the error of a flag file that has a second value after its object.
	errTrailingData = errors.New("invalid data after the top-level value")
	// ErrYAMLTooComplex is returned when a YAML flag document exceeds the expansion step or nesting depth limit.
	ErrYAMLTooComplex = errors.New("yaml document exceeds expansion limit")
)

// decodeError is an error of the decoder, kept as it is. The text of a decode error reaches the clients of the relay
// (the reason of a rejected flag set and the answers of the admin API), where it is compared with the text that GO
// Feature Flag gives for the same file, so no wording may be added to it. It matches the error that it holds for
// [errors.Is] and [errors.As].
type decodeError struct{ err error }

// ConvertToFlagStruct decodes a flag file (JSON, TOML, or YAML for any other format name) into its DTOs.
func ConvertToFlagStruct(
	loadedFlags []byte,
	fileFormat string,
) (map[string]DTO, error) {
	var (
		newFlags map[string]DTO
		err      error
	)

	switch strings.ToLower(fileFormat) {
	case "toml":
		newFlags, err = unmarshalTOML(loadedFlags)
	case "json":
		newFlags, err = decodeJSONFlags(loadedFlags)
	default:
		// default unmarshaller is YAML
		newFlags, err = decodeYAMLFlags(loadedFlags)
	}

	if err != nil {
		return newFlags, DecodeFlagsError(err)
	}

	return newFlags, nil
}

// decodeYAMLFlags unmarshals YAML into a node tree once. checkYAMLNode bounds whole-document nesting depth and alias
// expansion before decodeYAMLChunks decodes plain duplicate-free top-level mappings in fixed-size chunks to avoid
// gopkg.in/yaml.v3's quadratic uniqueKeys loop and per-chunk alias-ratio false positives on large shared anchors.
// Decode errors reuse the parsed tree.
func decodeYAMLFlags(data []byte) (map[string]DTO, error) {
	var root yaml.Node

	err := yamlsafe.Unmarshal(data, &root)
	if err != nil {
		return nil, decodeError{err: err}
	}

	aliasSteps := 0
	maxSteps := min(max(minYAMLAliasSteps, len(data)*yamlAliasStepsPerByte), maxYAMLAliasStepsCap)

	err = checkYAMLNode(&root, &aliasSteps, maxSteps, 0, false)
	if err != nil {
		return nil, decodeError{err: err}
	}

	if len(root.Content) > 0 && root.Content[0] != nil &&
		root.Content[0].Kind == yaml.MappingNode && isPlainUniqueMapping(root.Content[0]) {
		return decodeYAMLChunks(&root, root.Content[0])
	}

	var flags map[string]DTO

	err = yamlsafe.DecodeNode(&root, &flags)
	if err == nil {
		return flags, nil
	}

	if errors.Is(err, yamlsafe.ErrPanic) {
		return flags, decodeError{err: err}
	}

	return flags, NameYAMLFlags(&root, err)
}

func checkYAMLNode(node *yaml.Node, aliasSteps *int, maxSteps, depth int, expanding bool) error {
	if node == nil {
		return nil
	}

	if depth > maxYAMLDecodeDepth {
		return ErrYAMLTooComplex
	}

	if expanding {
		*aliasSteps++
		if *aliasSteps > maxSteps {
			return ErrYAMLTooComplex
		}
	}

	if node.Alias != nil {
		err := checkYAMLNode(node.Alias, aliasSteps, maxSteps, depth+1, true)
		if err != nil {
			return err
		}
	}

	for _, child := range node.Content {
		err := checkYAMLNode(child, aliasSteps, maxSteps, depth+1, expanding)
		if err != nil {
			return err
		}
	}

	return nil
}

func decodeYAMLChunks(root, top *yaml.Node) (map[string]DTO, error) {
	const (
		pairLen     = 2
		decodeChunk = 128
	)

	flags := make(map[string]DTO, len(top.Content)/pairLen)

	for start := 0; start < len(top.Content); start += pairLen * decodeChunk {
		end := min(start+pairLen*decodeChunk, len(top.Content))
		chunk := yaml.Node{Kind: yaml.MappingNode, Tag: "!!map", Content: top.Content[start:end]}

		decErr := yamlsafe.DecodeNode(&chunk, &flags)
		if decErr != nil {
			if errors.Is(decErr, yamlsafe.ErrPanic) {
				return flags, decodeError{err: decErr}
			}

			return flags, NameYAMLFlags(root, decErr)
		}
	}

	return flags, nil
}

func isPlainUniqueMapping(top *yaml.Node) bool {
	const pairLen = 2

	if len(top.Content)%pairLen != 0 {
		return false
	}

	seen := make(map[string]struct{}, len(top.Content)/pairLen)

	for i := 0; i < len(top.Content); i += pairLen {
		key := top.Content[i]
		if key.Kind != yaml.ScalarNode || (key.Tag == "!!merge" && key.Value == "<<") {
			return false
		}

		if _, dup := seen[key.Value]; dup {
			return false
		}

		seen[key.Value] = struct{}{}
	}

	return true
}

// decodeJSONFlags decodes a JSON flag file in one pass. A flag that is written twice is taken whole from its last
// place: encoding/json (v1) replaced the earlier flag, and encoding/json/v2 would merge the two, so a file that
// repeats a name is read again, each flag into a new value.
func decodeJSONFlags(data []byte) (map[string]DTO, error) {
	// a file with no name written twice, the usual one, is read by one call of v2 into the map
	var flags map[string]DTO

	err := json.Unmarshal(data, &flags, jsonkit.Lenient(), jsontext.AllowDuplicateNames(false))
	if !errors.Is(err, jsontext.ErrDuplicateName) {
		if err != nil {
			return nil, firstError(data, err)
		}

		return flags, nil
	}

	return decodeJSONFlagsReplacing(data)
}

// firstError is the error of a file that did not decode: the error of its syntax if it has one, as encoding/json (v1)
// checked the syntax of the whole file before it decoded it, else err, the error of the type of a value.
func firstError(data []byte, err error) error {
	var doc jsontext.Value

	syntaxErr := json.Unmarshal(data, &doc, jsonkit.Lenient())
	if syntaxErr != nil {
		return decodeError{syntaxErr}
	}

	return err
}

// decodeJSONFlagsReplacing reads a file that repeats a name, and takes each flag whole from its last place.
func decodeJSONFlagsReplacing(data []byte) (map[string]DTO, error) {
	dec := jsontext.NewDecoder(bytes.NewReader(data), jsonkit.Lenient())

	// the file is an object, as the first pass has read its brace: it has a repeated name
	//nolint:errcheck // caller advances past already-inspected token
	_, _ = dec.ReadToken()

	var err error

	flags := map[string]DTO{}

	for dec.PeekKind() == jsontext.KindString {
		name, nameErr := dec.ReadToken()
		if nameErr != nil {
			return nil, decodeError{nameErr}
		}

		key := name.String() // a token is void after the next call of the decoder

		var flag DTO

		err = json.UnmarshalDecode(dec, &flag, jsonkit.Lenient())
		if err != nil {
			return nil, fmt.Errorf("flag %q: %w", key, err)
		}

		flags[key] = flag
	}

	_, err = dec.ReadToken() // the closing brace
	if err != nil {
		return nil, decodeError{err}
	}

	// nothing but white space may follow the object
	_, err = dec.ReadValue()
	if !errors.Is(err, io.EOF) {
		if err != nil {
			return nil, decodeError{err}
		}

		return nil, errTrailingData
	}

	return flags, nil
}

// DecodeFlagsError is the error of a flag file that could not be decoded: the one [ConvertToFlagStruct] returns.
// A reader that decodes the file by another path reports its failure the same way.
func DecodeFlagsError(err error) error {
	return fmt.Errorf("decoding the flags: %w", err)
}

// NamedFlagError is err with the key of the flag it belongs to: the key is cut at 64 characters and quoted, so a key
// with a quote, a line break or a great length keeps the message on one short line. err stays reachable with
// [errors.Is] and [errors.As].
func NamedFlagError(key string, err error) error {
	return fmt.Errorf("%s: %w", flagLabel(key), err)
}

// flagLabel is `flag "key"`, the key cut and quoted as [NamedFlagError] does.
func flagLabel(key string) string {
	return fmt.Sprintf("flag %q", stringsx.TruncateRunes(key, maxFlagKey))
}

// Error implements error.
func (e decodeError) Error() string { return e.err.Error() }

// Unwrap returns the error of the decoder.
func (e decodeError) Unwrap() error { return e.err }
