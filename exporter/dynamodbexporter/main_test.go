//go:build !docker

package dynamodbexporter_test

import (
	"testing"

	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
)

// TestMain pins the clock: an exporter without its own clock reads clock.Now.
func TestMain(m *testing.M) {
	clocktest.Freeze()
	m.Run()
}
