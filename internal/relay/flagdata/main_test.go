package flagdata_test

import (
	"os"
	"testing"
	_ "time/tzdata" // the zone below does not depend on the zone files of the machine

	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
)

// goldenZone is the zone of the process for this package (UTC minus six hours in January): a TOML date or time with no
// offset is read in the zone of the server, so the built flags of the differential test, and its golden files, depend
// on it. It is set before anything reads the local zone.
const goldenZone = "America/Chicago"

func TestMain(m *testing.M) {
	err := os.Setenv("TZ", goldenZone)
	if err != nil {
		panic(err)
	}

	clocktest.Freeze()

	m.Run()
}
