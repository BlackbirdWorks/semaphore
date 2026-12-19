package linter

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/blackbirdworks/semaphore/cmd/cli/helper"
	"github.com/blackbirdworks/semaphore/flagspec/flagcheck"
	"github.com/blackbirdworks/semaphore/flagspec/flagfile"
	"github.com/blackbirdworks/semaphore/modules/core/legacy"
)

// Linter checks a flag configuration file for errors.
type Linter struct {
	// ReadFile reads the file; nil reads the files of the machine.
	ReadFile func(name string) ([]byte, error)
	// Warner receives the use of a legacy file name; nil is the warner of the command line, which logs through the
	// default logger of the process.
	Warner      *legacy.Warner
	InputFile   string
	InputFormat string
}

// Lint returns the errors found in the flag configuration file: a file that does not parse, a flag that is not
// valid, and a name that the file writes twice.
func (l *Linter) Lint() []error {
	warner := l.Warner
	if warner == nil {
		warner = helper.LegacyWarner(context.Background())
	}

	file, err := flagfile.Reader{ReadFile: l.ReadFile, Warner: warner}.Read(
		l.InputFile,
		l.InputFormat,
		flagfile.DefaultLocations(),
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

	// what the loader of the relay refuses and the engine's validation does not see: lint and serving agree
	if parseErr == nil && len(problems) == 0 {
		servingErr := flagfile.ServingProblem(file.Data, file.Format)
		if servingErr != nil {
			errs = append(errs, fmt.Errorf("%s: %w", file.Path, servingErr))
		}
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
