package readertest_test

import (
	"testing"

	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
)

// TestMain freezes the clock, which the reader reads.
func TestMain(m *testing.M) {
	clocktest.Freeze()

	m.Run()
}
