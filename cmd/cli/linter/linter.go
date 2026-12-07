package linter

import (
	"fmt"
	"slices"
	"strings"

	clihelper "github.com/blackbirdworks/semaphore/cmd/cli/helper"
	"github.com/blackbirdworks/semaphore/flagspec/flagcheck"
	"github.com/blackbirdworks/semaphore/flagspec/flagfile"
)

// Linter checks a flag configuration file for errors.
type Linter struct {
	InputFile   string
	InputFormat string
}

// Lint returns the errors found in the flag configuration file: a file that does not parse, a flag that is not
// valid, and a name that the file writes twice.
func (l *Linter) Lint() []error {
	file, err := flagfile.Read(
		l.InputFile,
		l.InputFormat,
		flagfile.DefaultLocations(),
		clihelper.LegacyWarner(),
	)
	if err != nil {
		return []error{err}
	}

	flags, parseErr := flagfile.ParseConfig(file.Data, file.Format)
	duplicates := flagfile.DuplicateNames(file.Data, file.Format)

	// a file that fails to parse for another reason than a repeated name is reported by that reason
	if parseErr != nil && len(duplicates) == 0 {
		return []error{fmt.Errorf("%s: %w", file.Path, parseErr)}
	}

	problems := slices.Concat(duplicates, flagfile.ValidateFlags(flags))

	errs := make([]error, 0, len(problems)+1)
	for _, flagErr := range problems {
		errs = append(errs, fmt.Errorf("%s: %w", file.Path, flagErr))
	}

	// what else is wrong with a file that repeats a name is reported after the repeats
	rest := flagfile.ParseProblem(parseErr, file.Format, duplicates)
	if rest != nil {
		errs = append(errs, fmt.Errorf("%s: %w", file.Path, rest))
	}

	// the relay refuses a TOML file with two keys of one field that differ only in case: lint says so with its text
	if parseErr == nil && strings.EqualFold(file.Format, "toml") {
		keysErr := flagcheck.CheckTOMLKeys(file.Data)
		if keysErr != nil {
			errs = append(errs, fmt.Errorf("%s: %w", file.Path, keysErr))
		}
	}

	return errs
}
