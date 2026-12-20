package flagfile

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"strings"
	"syscall"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/modules/core/dto"
	"github.com/blackbirdworks/semaphore/modules/core/legacy"
)

var (
	errImpossibleToFindConfig     = errors.New("impossible to find config file")
	errImpossibleToFindConfigFile = errors.New("impossible to find config file in the default locations")
)

// File is the content of a flag file and the format to read it in.
type File struct {
	// Path is the file that was read.
	Path string
	// Format is the format to give to [ParseConfig].
	Format string
	// Data is the content of the file.
	Data []byte
}

// Reader reads flag files through the seams of its fields; the zero value reads the files of the machine and reports
// nothing.
type Reader struct {
	// ReadFile reads a file; nil is [os.ReadFile].
	ReadFile func(name string) ([]byte, error)
	// Stat tells whether a file exists; nil is [os.Stat]. A default location is only asked for it after a read
	// that was refused: a file that exists stops the search, a path that cannot be looked at (a folder before it
	// cannot be entered) is skipped.
	Stat func(name string) (fs.FileInfo, error)
	// Warner receives the use of a legacy file name; nil drops it.
	Warner *legacy.Warner
}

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

// LoadConfigFile reads the flag file at inputFilePath, or the first one found in defaultLocations (the
// default locations when nil), and parses it. The use of the legacy file name is reported through warner.
func LoadConfigFile(
	inputFilePath, configFormat string,
	defaultLocations []string,
	warner *legacy.Warner,
) (map[string]dto.DTO, error) {
	return Reader{Warner: warner}.Load(inputFilePath, configFormat, defaultLocations)
}

// Load is [LoadConfigFile] through r.
func (r Reader) Load(inputFilePath, configFormat string, defaultLocations []string) (map[string]dto.DTO, error) {
	file, err := r.Read(inputFilePath, configFormat, defaultLocations)
	if err != nil {
		return nil, err
	}

	flags, err := ParseConfig(file.Data, file.Format)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", file.Path, err)
	}

	return flags, nil
}

// Read reads the flag file at inputFilePath, or the first one found in defaultLocations (the default
// locations when nil), and does not parse it. The use of the legacy file name is reported through warner.
func Read(
	inputFilePath, configFormat string,
	defaultLocations []string,
	warner *legacy.Warner,
) (File, error) {
	return Reader{Warner: warner}.Read(inputFilePath, configFormat, defaultLocations)
}

// Read is [Read] through r. A file is found by reading it: there is no check that comes before the read, so a file
// that is replaced between the two cannot be read in the other state.
func (r Reader) Read(inputFilePath, configFormat string, defaultLocations []string) (File, error) {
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
		file, err := r.readConfigFile(inputFilePath, configFormat)
		if errors.Is(err, fs.ErrNotExist) {
			return File{}, fmt.Errorf("%w %s", errImpossibleToFindConfig, inputFilePath)
		}

		return file, err
	}

	file, found, err := r.scan(defaultLocations, fileNames, supportedExtensions)
	if found || err != nil {
		return file, err
	}

	return File{}, fmt.Errorf("%w [%s]", errImpossibleToFindConfigFile,
		strings.Join(defaultLocations, ","),
	)
}

// scan reads the first flag file of the locations, in the order of the locations, the names and the extensions.
func (r Reader) scan(locations, fileNames, extensions []string) (File, bool, error) {
	for _, location := range locations {
		for _, filename := range fileNames {
			for _, ext := range extensions {
				configFile := fmt.Sprintf("%s%s.%s", location, filename, ext)

				file, skip, err := r.tryDefault(configFile, ext)
				if skip {
					continue
				}

				if err != nil {
					return File{}, false, err
				}

				if filename != fileNames[0] {
					r.Warner.Warn(legacy.KindFlagFile, fmt.Sprintf(
						"the flag file %s uses the legacy name %s, it is still accepted, rename it to %s.%s",
						configFile, filename, fileNames[0], ext))
				}

				return file, true, nil
			}
		}
	}

	return File{}, false, nil
}

// tryDefault reads a file of a default location. skip is true when the file is not there: it does not exist, a part
// of its path is a file, or a folder before it cannot be entered.
func (r Reader) tryDefault(configFile, ext string) (File, bool, error) {
	file, err := r.readConfigFile(configFile, ext)

	switch {
	case errors.Is(err, fs.ErrNotExist), errors.Is(err, syscall.ENOTDIR):
		return File{}, true, nil
	case errors.Is(err, fs.ErrPermission) && !r.exists(configFile):
		return File{}, true, nil
	}

	return file, false, err
}

// exists tells whether the file can be looked at.
func (r Reader) exists(name string) bool {
	stat := r.Stat
	if stat == nil {
		stat = os.Stat
	}

	_, err := stat(name)

	return err == nil
}

func (r Reader) readConfigFile(configFile, configFormat string) (File, error) {
	read := os.ReadFile
	if r.ReadFile != nil {
		read = r.ReadFile
	}

	dat, err := read(configFile)
	if err != nil {
		return File{}, fmt.Errorf("read config file %s: %w", configFile, err)
	}

	return File{Path: configFile, Format: configFormat, Data: dat}, nil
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

// ServingProblem is why the relay would refuse a JSON or YAML flag file that [ParseConfig] and the engine's own
// validation accept. The loader of the relay reads the file with [flagspec.UnmarshalFlags] (the strict reader of the
// document format) and then runs [flagspec.ValidateFlags] on what it read; this runs the same two, and returns the
// failure of either one as it is: a file that the strict reader cannot read is a problem, never "nothing to report".
// A TOML file is not read by the strict reader (the relay decodes it with [ParseConfig] and checks its keys, which
// the callers do), so its result is nil. The result is nil when the loader accepts the file.
func ServingProblem(data []byte, configFormat string) error {
	format := strings.ToLower(configFormat)
	if format == formatTOML {
		return nil
	}

	if format != formatJSON {
		format = flagspec.FormatYAML
	}

	flags, _, err := flagspec.UnmarshalFlags(data, format)
	if err != nil {
		return fmt.Errorf("the relay refuses the file: %w", err)
	}

	err = flagspec.ValidateFlags(flags)
	if err != nil {
		return fmt.Errorf("the relay refuses the file: %w", err)
	}

	return nil
}
