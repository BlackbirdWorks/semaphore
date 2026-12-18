package segments_test

import "fmt"

// wrapCall names the call that failed, and keeps a call that did not fail as no error.
func wrapCall(call string, err error) error {
	if err == nil {
		return nil
	}

	return fmt.Errorf("%s: %w", call, err)
}
