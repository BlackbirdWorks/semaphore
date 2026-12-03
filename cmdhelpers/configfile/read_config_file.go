package configfile

import (
	"errors"
	"fmt"
	"os"
	"strings"

	"github.com/blackbirdworks/semaphore/modules/core/dto"
	"github.com/blackbirdworks/semaphore/modules/core/legacy"
)

var (
	errImpossibleToFindConfig     = errors.New("impossible to find config file")
	errImpossibleToFindConfigFile = errors.New("impossible to find config file in the default locations")
)

// DefaultLocations returns the folders searched for the flag file when no path is given.
func DefaultLocations() []string {
	return []string{
		"./",
		"/semaphore/",
		"/etc/opt/semaphore/",
		"/goff/",
		"/etc/opt/goff/",
	}
}

// flagFileNames returns the names of the flag file searched in the default locations, in this order. The
// first one is the name of Semaphore.
func flagFileNames() []string {
	return []string{"flags.semaphore", "flags.goff"}
}

// FlagFile is the content of a flag file and the format to read it in.
type FlagFile struct {
	// Path is the file that was read.
	Path string
	// Format is the format to give to [ParseConfig].
	Format string
	// Data is the content of the file.
	Data []byte
}

// LoadConfigFile reads the flag file at inputFilePath, or the first one found in defaultLocations (the
// default locations when nil), and parses it. The use of the legacy file name is reported through warner.
func LoadConfigFile(
	inputFilePath, configFormat string,
	defaultLocations []string,
	warner *legacy.Warner,
) (map[string]dto.DTO, error) {
	file, err := ReadFlagFile(inputFilePath, configFormat, defaultLocations, warner)
	if err != nil {
		return nil, err
	}

	flags, err := ParseConfig(file.Data, file.Format)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", file.Path, err)
	}

	return flags, nil
}

// ReadFlagFile reads the flag file at inputFilePath, or the first one found in defaultLocations (the default
// locations when nil), and does not parse it. The use of the legacy file name is reported through warner.
func ReadFlagFile(
	inputFilePath, configFormat string,
	defaultLocations []string,
	warner *legacy.Warner,
) (FlagFile, error) {
	if defaultLocations == nil {
		defaultLocations = DefaultLocations()
	}

	fileNames := flagFileNames()
	supportedExtensions := []string{
		"yaml",
		formatTOML,
		formatJSON,
		"yml",
	}

	if inputFilePath != "" {
		_, err := os.Stat(inputFilePath)
		if err != nil {
			return FlagFile{}, fmt.Errorf("%w %s", errImpossibleToFindConfig, inputFilePath)
		}

		return readConfigFile(inputFilePath, configFormat)
	}

	for _, location := range defaultLocations {
		for _, filename := range fileNames {
			for _, ext := range supportedExtensions {
				configFile := fmt.Sprintf("%s%s.%s", location, filename, ext)

				_, err := os.Stat(configFile)
				if err != nil {
					continue
				}

				if filename != fileNames[0] {
					warner.Warn(legacy.KindFlagFile, fmt.Sprintf(
						"the flag file %s uses the legacy name %s, it is still accepted, rename it to %s.%s",
						configFile, filename, fileNames[0], ext))
				}

				return readConfigFile(configFile, ext)
			}
		}
	}

	return FlagFile{}, fmt.Errorf("%w [%s]", errImpossibleToFindConfigFile,
		strings.Join(defaultLocations, ","),
	)
}

func readConfigFile(configFile, configFormat string) (FlagFile, error) {
	dat, err := os.ReadFile(configFile)
	if err != nil {
		return FlagFile{}, fmt.Errorf("read config file %s: %w", configFile, err)
	}

	return FlagFile{Path: configFile, Format: configFormat, Data: dat}, nil
}

// ParseConfig parses the content of a flag file in the given format (toml, json or yaml).
// Any format other than toml or json is parsed as YAML.
// It uses the same parser as the retrievers.
func ParseConfig(data []byte, configFormat string) (map[string]dto.DTO, error) {
	flags, err := dto.ConvertToFlagStruct(data, configFormat)
	if err != nil {
		format := strings.ToLower(configFormat)
		if format != formatTOML && format != formatJSON {
			format = "yaml"
		}

		return nil, fmt.Errorf("could not parse file (%s): %w", format, err)
	}

	return flags, nil
}
