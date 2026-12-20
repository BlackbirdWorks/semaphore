//go:build docker

package corehttp_test

import (
	"os"
	"testing"

	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
	"github.com/blackbirdworks/semaphore/testhelpers/gopherstack"
)

// TestMain pins the clock once for the whole package: the scheduled flags and the dates are relative to it. It starts
// the shared gopherstack emulator, which serves the S3 flag sources.
func TestMain(m *testing.M) {
	clocktest.Freeze()

	os.Exit(gopherstack.Main(m))
}
