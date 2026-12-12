//go:build !docker

package dynamodbexporter_test

import (
	"os"
	"testing"

	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/leakwait"
)

// TestMain pins the clock (an exporter without its own clock reads clock.Now) and checks that no background retry
// outlives its exporter: every test closes the exporters it makes.
func TestMain(m *testing.M) {
	clocktest.Freeze()

	code := m.Run()

	os.Exit(leakwait.Finish(os.Stderr, leakwait.Bound, code, "the background retry of an exporter",
		leakwait.Contains("dynamodbexporter.(*Exporter).startRetry", "dynamodbexporter.(*Exporter).startRollUp")))
}
