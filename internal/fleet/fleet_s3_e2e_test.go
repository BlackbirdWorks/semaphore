//go:build docker

package fleet_test

import (
	"testing"

	"github.com/blackbirdworks/semaphore/testhelpers/gopherstack"
)

// TestE2E_FleetS3Store runs the fleet on a bucket of the emulator. It does not run in parallel: it counts the
// goroutines of the process before and after the run.
func TestE2E_FleetS3Store(t *testing.T) {
	t.Setenv(serialEnv, "1") // forbids t.Parallel: the test counts the goroutines of the process

	srv := gopherstack.Connect(t)
	bucket := srv.CreateBucket(t, "fleet")

	runFleet(t, &fleetStore{
		api: srv.S3Client(t),
		env: map[string]string{"FLEET_AK": gopherstack.AccessKey, "FLEET_SK": gopherstack.SecretKey},
		connection: "{type: s3, endpoint: " + srv.Endpoint + ", region: " + gopherstack.Region + ", bucket: " + bucket +
			", pathStyle: true, credentials: {type: static, accessKeyId: {fromEnv: FLEET_AK}, " +
			"secretAccessKey: {fromEnv: FLEET_SK}}}",
		bucket: bucket,
	})
}
