package dto

import (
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
		err = jsonv2.Unmarshal(loadedFlags, &newFlags, jsonkit.Lenient())
	default:
		// default unmarshaller is YAML
		err = yaml.Unmarshal(loadedFlags, &newFlags)
	}

	if err != nil {
		return newFlags, DecodeFlagsError(err)
	}

	return newFlags, nil
}

// DecodeFlagsError is the error of a flag file that could not be decoded: the one [ConvertToFlagStruct] returns.
// A reader that decodes the file by another path reports its failure the same way.
func DecodeFlagsError(err error) error {
	return fmt.Errorf("decoding the flags: %w", err)
}
