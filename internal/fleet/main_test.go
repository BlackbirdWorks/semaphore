package fleet_test

import (
	"os"
	"testing"
)

// TestMain pins the clock: the time shapes of the fleet are placed around it. With the docker tag it also starts the
// shared emulator (see run_docker_test.go).
func TestMain(m *testing.M) {
	os.Exit(run(m))
}
