package flagdata_test

import (
	"os"
	"testing"
	_ "time/tzdata" // the zone below does not depend on the zone files of the machine

	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
)

// goldenZone is the zone of the process for this package (UTC minus six hours in January). It is not UTC on purpose: a
// TOML date or time with no offset is read as UTC, and the golden files must not depend on the zone of the machine.
// It is set before anything reads the local zone, except in the process that a test starts with a zone of its own.
const goldenZone = "America/Chicago"

func TestMain(m *testing.M) {
	if os.Getenv(zoneHelperEnv) == "" {
		err := os.Setenv("TZ", goldenZone)
		if err != nil {
			panic(err)
		}
	}

	clocktest.Freeze()

	m.Run()
}
