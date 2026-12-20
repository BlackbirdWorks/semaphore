package segments_test

import (
	"fmt"
)

// errOf is the error of a call that also returns a value that the row does not look at.
func errOf[T any](_ T, err error) error { return err }

// wrapCall names the call of a fake that failed, and keeps a call that did not fail as no error.
func wrapCall(call string, err error) error {
	if err == nil {
		return nil
	}

	return fmt.Errorf("%s: %w", call, err)
}
