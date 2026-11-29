//go:build docker

package fleet_test

import (
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/testhelpers/gopherstack"
)

// s3Path is the prefix of the objects of the exporter.
const s3Path = "events"

// s3Sink is the S3 exporter on a bucket of the emulator.
func s3Sink(t *testing.T) *eventSink {
	t.Helper()

	srv := gopherstack.Connect(t)
	bucket := srv.CreateBucket(t, "events")

	// the reader has a transport of its own, so that its idle connections (one per object it reads) can be closed
	// when the run ends: the goroutine count of the run then does not depend on how many objects there are
	transport := &http.Transport{}
	cfg := srv.MustAwsConfig(t)
	cfg.HTTPClient = &http.Client{Transport: transport}
	api := s3.NewFromConfig(cfg)

	return &eventSink{
		connections: "  ev: {type: s3, endpoint: " + srv.Endpoint + ", region: " + gopherstack.Region +
			", bucket: " + bucket +
			", pathStyle: true, credentials: {type: static, accessKeyId: {fromEnv: FLEET_AK}, " +
			"secretAccessKey: {fromEnv: FLEET_SK}}}\n",
		env:     map[string]string{"FLEET_AK": gopherstack.AccessKey, "FLEET_SK": gopherstack.SecretKey},
		section: "{kind: s3, connection: ev, path: " + s3Path + ", format: json, flushInterval: 1h, maxEventInMemory: 64}",
		release: transport.CloseIdleConnections,
		read: func(t *testing.T) []string {
			t.Helper()

			var out []string

			pages := s3.NewListObjectsV2Paginator(api, &s3.ListObjectsV2Input{
				Bucket: aws.String(bucket), Prefix: aws.String(s3Path),
			})
			for pages.HasMorePages() {
				page, err := pages.NextPage(t.Context())
				require.NoError(t, err)

				for _, object := range page.Contents {
					got, getErr := api.GetObject(
						t.Context(), &s3.GetObjectInput{Bucket: aws.String(bucket), Key: object.Key},
					)
					require.NoError(t, getErr)

					body, readErr := io.ReadAll(got.Body)
					require.NoError(t, readErr)
					require.NoError(t, got.Body.Close())

					out = append(out, eventIDs(t, strings.NewReader(string(body)))...)
				}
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
