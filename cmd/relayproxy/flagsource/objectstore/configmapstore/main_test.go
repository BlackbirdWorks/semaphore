package configmapstore_test

import (
	"os"
	"testing"

	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
)

// TestMain pins the clock: the fake stamps the creation time of a ConfigMap with it.
func TestMain(m *testing.M) {
	clocktest.Freeze()

	os.Exit(m.Run())
}
