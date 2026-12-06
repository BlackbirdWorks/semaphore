package postgresstore_test

import (
	"testing"

	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
)

// TestMain pins the clock of the process; the stores of these tests read their own, stepped, clock.
func TestMain(m *testing.M) {
	clocktest.Freeze()
	m.Run()
}
