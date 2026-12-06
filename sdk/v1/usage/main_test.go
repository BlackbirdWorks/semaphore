package usage_test

import (
	"os"
	"testing"
	_ "time/tzdata" // the zone below does not depend on the zone files of the machine

	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
)

// machineZone is the zone of the process for this package: UTC plus five and a half hours, a zone whose offset is not
// a whole hour. The reader must give the same answers on a machine that is not set to UTC, and the keys of the buckets
// are UTC. It is set before anything reads the local zone.
const machineZone = "Asia/Kolkata"

func TestMain(m *testing.M) {
	err := os.Setenv("TZ", machineZone)
	if err != nil {
		panic(err)
	}

	clocktest.Freeze()
	m.Run()
}
