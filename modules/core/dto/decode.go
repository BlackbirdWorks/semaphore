package dto

import (
	"bytes"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"strings"

	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/stringsx"
)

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
		err = unmarshalTOML(loadedFlags, &newFlags)
	case "json":
		newFlags, err = decodeJSONFlags(loadedFlags)
	default:
		// default unmarshaller is YAML
		err = nameYAMLFlag(loadedFlags, yaml.Unmarshal(loadedFlags, &newFlags))
	}

	if err != nil {
		return newFlags, DecodeFlagsError(err)
	}

	return newFlags, nil
}

// decodeJSONFlags decodes a JSON flag file in one pass. A flag that is written twice is taken whole from its last
// place: encoding/json (v1) replaced the earlier flag, and encoding/json/v2 would merge the two, so a file that
// repeats a name is read again, each flag into a new value.
func decodeJSONFlags(data []byte) (map[string]DTO, error) {
	// a file with no name written twice, the usual one, is read by one call of v2 into the map
	var flags map[string]DTO

	err := jsonv2.Unmarshal(data, &flags, jsonkit.Lenient(), jsontext.AllowDuplicateNames(false))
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

	syntaxErr := jsonv2.Unmarshal(data, &doc, jsonkit.Lenient())
	if syntaxErr != nil {
		return fmt.Errorf("%w", syntaxErr)
	}

	return fmt.Errorf("%w", err)
}

// decodeJSONFlagsReplacing reads a file that repeats a name, and takes each flag whole from its last place.
func decodeJSONFlagsReplacing(data []byte) (map[string]DTO, error) {
	dec := jsontext.NewDecoder(bytes.NewReader(data), jsonkit.Lenient())

	// the file is an object, as the first pass has read its brace: it has a repeated name
	_, _ = dec.ReadToken()

	var err error

	flags := map[string]DTO{}

	for dec.PeekKind() == jsontext.KindString {
		name, nameErr := dec.ReadToken()
		if nameErr != nil {
			return nil, fmt.Errorf("%w", nameErr)
		}

		key := name.String() // a token is void after the next call of the decoder

		var flag DTO

		err = jsonv2.UnmarshalDecode(dec, &flag, jsonkit.Lenient())
		if err != nil {
			return nil, fmt.Errorf("flag %q: %w", key, err)
		}

		flags[key] = flag
	}

	_, err = dec.ReadToken() // the closing brace
	if err != nil {
		return nil, fmt.Errorf("%w", err)
	}

	// nothing but white space may follow the object
	_, err = dec.ReadValue()
	if !errors.Is(err, io.EOF) {
		if err != nil {
			return nil, fmt.Errorf("%w", err)
		}

		return nil, errTrailingData
	}

	return flags, nil
}

// errTrailingData is the error of a flag file that has a second value after its object.
var errTrailingData = errors.New("invalid data after the top-level value")

// DecodeFlagsError is the error of a flag file that could not be decoded: the one [ConvertToFlagStruct] returns.
// A reader that decodes the file by another path reports its failure the same way.
func DecodeFlagsError(err error) error {
	return fmt.Errorf("decoding the flags: %w", err)
}

// nameYAMLFlag says which flag a failure to decode a YAML file belongs to, as a JSON file does: it decodes the flags
// one at a time and names the first one that fails. A failure that no single flag shows (a syntax error, a file that is
// not a mapping) is err as it is.
func nameYAMLFlag(data []byte, err error) error {
	if err == nil {
		return nil
	}

	var root yaml.Node

	if yaml.Unmarshal(data, &root) != nil || len(root.Content) != 1 || root.Content[0].Kind != yaml.MappingNode {
		return err
	}

	pairs := root.Content[0].Content

	for i := 0; i+1 < len(pairs); i += 2 {
		var flag DTO

		if pairs[i+1].Decode(&flag) != nil {
			return NamedFlagError(pairs[i].Value, err)
		}
	}

	return err
}

// maxFlagKey is the number of characters of a flag key that an error repeats.
const maxFlagKey = 64

// NamedFlagError is err with the key of the flag it belongs to: the key is cut at 64 characters and quoted, so a key
// with a quote, a line break or a great length keeps the message on one short line. err stays reachable with [errors.Is]
// and [errors.As].
func NamedFlagError(key string, err error) error {
	return fmt.Errorf("flag %q: %w", stringsx.TruncateRunes(key, maxFlagKey), err)
}
