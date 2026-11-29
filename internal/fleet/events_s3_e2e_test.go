//go:build docker

package fleet_test

import (
	"bytes"
	"testing"

	"github.com/blackbirdworks/semaphore/testhelpers/gopherstack"
)

// s3Path is the prefix of the objects of the exporter.
const s3Path = "events"

// s3Sink is the S3 exporter on a bucket of the emulator.
func s3Sink(t *testing.T) *eventSink {
	t.Helper()

	srv := gopherstack.Connect(t)
	bucket := srv.CreateBucket(t, "events")

	return &eventSink{
		connections: "  ev: {type: s3, endpoint: " + srv.Endpoint + ", region: " + gopherstack.Region +
			", bucket: " + bucket +
			", pathStyle: true, credentials: {type: static, accessKeyId: {fromEnv: FLEET_AK}, " +
			"secretAccessKey: {fromEnv: FLEET_SK}}}\n",
		env: map[string]string{"FLEET_AK": gopherstack.AccessKey, "FLEET_SK": gopherstack.SecretKey},
		// every event stays in memory until the drain at the stop: the exporter names an object by the second of its
		// flush, so that two flushes of one second write the same object and the first one is lost
		section: "{kind: s3, connection: ev, path: " + s3Path + ", format: json, flushInterval: 1h, " +
			"maxEventInMemory: 1000000}",
		read: func(t *testing.T) []string {
			t.Helper()

			keys := srv.ListKeys(t, bucket, s3Path)
			out := make([]string, 0, len(keys))

			for _, key := range keys {
				out = append(out, eventIDs(t, bytes.NewReader(srv.GetObject(t, bucket, key)))...)
			}

			return out
		},
	}
}

// TestE2E_FleetEvents_S3Exporter runs the accounting on the S3 exporter, on a bucket of the emulator. The test does not
// run in parallel: it counts the goroutines of the process.
func TestE2E_FleetEvents_S3Exporter(t *testing.T) {
	t.Setenv(serialEnv, "1") // forbids t.Parallel: the test counts the goroutines of the process

	runEvents(t, s3Sink(t))
}
