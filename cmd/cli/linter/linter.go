package linter

import (
	"fmt"
	"slices"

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
	duplicates := helper.DuplicateNames(file.Data, file.Format)

	// a file that fails to parse for another reason than a repeated name is reported by that reason
	if parseErr != nil && len(duplicates) == 0 {
		return []error{fmt.Errorf("%s: %w", file.Path, parseErr)}
	}

	problems := slices.Concat(duplicates, helper.ValidateFlags(flags))

	errs := make([]error, 0, len(problems)+1)
	for _, flagErr := range problems {
		errs = append(errs, fmt.Errorf("%s: %w", file.Path, flagErr))
	}

	// what else is wrong with a file that repeats a name is reported after the repeats
	rest := helper.ParseProblem(parseErr, file.Format, duplicates)
	if rest != nil {
		errs = append(errs, fmt.Errorf("%s: %w", file.Path, rest))
	}

	return errs
}
