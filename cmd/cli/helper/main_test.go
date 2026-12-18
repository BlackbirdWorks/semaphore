package helper_test

import (
	"fmt"
	"os"
	"testing"
)

// TestMain switches the colour of the output off once for the whole package: the environment is process-wide,
// so the tests must not toggle it.
func TestMain(m *testing.M) {
	err := os.Setenv(envNoColor, "1")
	if err != nil {
		_, _ = fmt.Fprintln(os.Stderr, err)

		os.Exit(1)
	}

	m.Run()
}
