package ofrepconformance_test

import (
	"testing"
	"time"

	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
)

func TestMain(m *testing.M) {
	// the relay dates each configuration it makes with the clock: a clock that steps keeps the dates in order
	clocktest.FreezeStepping(time.Second)
	m.Run()
}
