//go:build docker

package dynamosegment_test

import (
	"os"
	"testing"

	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
	"github.com/blackbirdworks/semaphore/testhelpers/gopherstack"
)

// TestMain freezes the clock and starts the shared gopherstack emulator, which serves DynamoDB, for the docker tests.
func TestMain(m *testing.M) {
	clocktest.Freeze()

	os.Exit(gopherstack.Main(m))
}
