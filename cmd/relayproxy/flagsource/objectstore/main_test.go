package objectstore_test

import (
	"testing"

	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
)

// TestMain pins the clock.
func TestMain(m *testing.M) {
	clocktest.Freeze()

	m.Run()
}
