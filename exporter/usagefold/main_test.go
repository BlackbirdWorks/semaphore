package usagefold_test

import (
	"testing"

	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
)

// TestMain pins the clock: a fold with no Now takes clock.Now.
func TestMain(m *testing.M) {
	clocktest.Freeze()
	m.Run()
}
