package cliapp_test

import (
	"fmt"
	"os"
	"testing"

	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
)

// TestMain pins the clock once for the whole package: the product code under test stamps events and
// dates with clock.Now, and the fixtures are built relative to clocktest.Instant. It also switches the colour of the
// output off: the environment is process-wide, so the tests must not toggle it.
func TestMain(m *testing.M) {
	clocktest.Freeze()

	err := os.Setenv("NO_COLOR", "1")
	if err != nil {
		_, _ = fmt.Fprintln(os.Stderr, err)

		os.Exit(1)
	}

	m.Run()
}
