package valkeystore_test

import (
	"testing"

	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
)

// TestMain pins the clock: the TLS stub signs its certificates with it.
func TestMain(m *testing.M) {
	clocktest.Freeze()
	m.Run()
}
