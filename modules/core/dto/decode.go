package dto

import (
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"fmt"
	"strings"

	"github.com/pelletier/go-toml/v2"
	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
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
		err = toml.Unmarshal(loadedFlags, &newFlags)
	case "json":
		newFlags, err = decodeJSONFlags(loadedFlags)
	default:
		// default unmarshaller is YAML
		err = yaml.Unmarshal(loadedFlags, &newFlags)
	}

	if err != nil {
		return newFlags, DecodeFlagsError(err)
	}

	return newFlags, nil
}

// decodeJSONFlags decodes a JSON flag file. A flag that is written twice is taken whole from its last place:
// encoding/json (v1) replaced the earlier flag, and encoding/json/v2 would merge the two, so each flag is decoded
// from its own text.
func decodeJSONFlags(data []byte) (map[string]DTO, error) {
	// the syntax of the whole file is checked first, as v1 did: a file that is not JSON gets the error of its syntax
	var doc jsontext.Value

	err := jsonv2.Unmarshal(data, &doc, jsonkit.Lenient())
	if err != nil {
		return nil, fmt.Errorf("%w", err)
	}

	var raw map[string]jsontext.Value

	err = jsonv2.Unmarshal(doc, &raw, jsonkit.Lenient())
	if err != nil {
		return nil, fmt.Errorf("%w", err)
	}

	var flags map[string]DTO // nil for a JSON null, as it always was

	if raw != nil {
		flags = make(map[string]DTO, len(raw))
	}

	for key, text := range raw {
		var flag DTO

		err = jsonv2.Unmarshal(text, &flag, jsonkit.Lenient())
		if err != nil {
			return nil, fmt.Errorf("flag %q: %w", key, err)
		}

		flags[key] = flag
	}

	return flags, nil
}

// DecodeFlagsError is the error of a flag file that could not be decoded: the one [ConvertToFlagStruct] returns.
// A reader that decodes the file by another path reports its failure the same way.
func DecodeFlagsError(err error) error {
	return fmt.Errorf("decoding the flags: %w", err)
}
