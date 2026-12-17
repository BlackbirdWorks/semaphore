package helper_test

import (
	"fmt"
	"os"
	"testing"
)

// TestMain switches the colour of the output off once for the whole package: the environment is process-wide,
// so the tests must not toggle it.
func TestMain(m *testing.M) {
	if err := os.Setenv("NO_COLOR", "1"); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}

	m.Run()
}
