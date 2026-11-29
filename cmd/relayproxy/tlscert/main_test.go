package tlscert_test

import (
	"testing"

	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
)

// TestMain pins the clock once for the whole package: the generated certificates are dated by clock.Now.
func TestMain(m *testing.M) {
	clocktest.Freeze()
	m.Run()
}
