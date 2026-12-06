package valkeyexporter_test

import (
	"testing"

	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
)

// TestMain pins the clock: the exporter prunes and expires against clock.Now.
func TestMain(m *testing.M) {
	clocktest.Freeze()
	m.Run()
}
