//go:build docker

package fleet_test

import (
	"net/http"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/s3"

	"github.com/blackbirdworks/semaphore/testhelpers/gopherstack"
)

// publishConns is the number of connections that the publisher keeps: its concurrency and the manifest.
const publishConns = 9

// TestE2E_FleetS3Store runs the fleet on a bucket of the emulator. It does not run in parallel: it counts the
// goroutines of the process before and after the run.
func TestE2E_FleetS3Store(t *testing.T) {
	t.Setenv(serialEnv, "1") // forbids t.Parallel: the test counts the goroutines of the process

	srv := gopherstack.Connect(t)
	bucket := srv.CreateBucket(t, "fleet")

	// the publisher has a transport of its own, so that its idle connections can be closed when the run ends
	transport := &http.Transport{MaxIdleConnsPerHost: publishConns}
	cfg := srv.MustAwsConfig(t)
	cfg.HTTPClient = &http.Client{Transport: transport}

	runFleet(t, &fleetStore{
		api:     s3.NewFromConfig(cfg),
		release: transport.CloseIdleConnections,
		env:     map[string]string{"FLEET_AK": gopherstack.AccessKey, "FLEET_SK": gopherstack.SecretKey},
		connection: "{type: s3, endpoint: " + srv.Endpoint + ", region: " + gopherstack.Region + ", bucket: " + bucket +
			", pathStyle: true, credentials: {type: static, accessKeyId: {fromEnv: FLEET_AK}, " +
			"secretAccessKey: {fromEnv: FLEET_SK}}}",
		bucket: bucket,
	})
}
