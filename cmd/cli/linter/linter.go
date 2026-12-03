package linter

import (
	"fmt"

	clihelper "github.com/blackbirdworks/semaphore/cmd/cli/helper"
	helper "github.com/blackbirdworks/semaphore/cmdhelpers/configfile"
)

// Linter checks a flag configuration file for errors.
type Linter struct {
	InputFile   string
	InputFormat string
}

// Lint returns the errors found in the flag configuration file: a file that does not parse, a flag that is not
// valid, and a name that the file writes twice.
func (l *Linter) Lint() []error {
	file, err := helper.ReadFlagFile(
		l.InputFile,
		l.InputFormat,
		helper.DefaultLocations(),
		clihelper.LegacyWarner(),
	)
	if err != nil {
		return []error{err}
	}

	flags, parseErr := helper.ParseConfig(file.Data, file.Format)
	problems := helper.ValidateFile(flags, file.Data, file.Format)

	// a YAML or TOML file that repeats a name does not parse: the duplicates say why
	if parseErr != nil && len(problems) == 0 {
		return []error{fmt.Errorf("%s: %w", file.Path, parseErr)}
	}

	errs := make([]error, 0, len(problems))
	for _, flagErr := range problems {
		errs = append(errs, fmt.Errorf("%s: %w", l.InputFile, flagErr))
	}

	return errs
}
