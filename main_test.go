package semaphore_test

import (
	"testing"

	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
)

// TestMain pins the clock once for the whole package to one static instant.
func TestMain(m *testing.M) {
	clocktest.Freeze()
	m.Run()
}
