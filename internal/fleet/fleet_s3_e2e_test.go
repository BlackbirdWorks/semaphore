//go:build docker

package fleet_test

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	"github.com/blackbirdworks/semaphore/testhelpers/gopherstack"
)

// writerConns is the number of connections that the writer of the files keeps.
const writerConns = 9

// TestE2E_FleetS3Store runs the fleet on a bucket of the emulator. It does not run in parallel: it counts the
// goroutines of the process before and after the run.
func TestE2E_FleetS3Store(t *testing.T) {
	t.Setenv(serialEnv, "1") // forbids t.Parallel: the test counts the goroutines of the process

	srv := gopherstack.Connect(t)
	bucket := srv.CreateBucket(t, "fleet")

	// the writer has a transport of its own, so that its idle connections can be closed when the run ends
	transport := &http.Transport{MaxIdleConnsPerHost: writerConns}
	cfg := srv.MustAwsConfig(t)
	cfg.HTTPClient = &http.Client{Transport: transport}
	api := s3.NewFromConfig(cfg)

	runFleet(t, &fleetStore{
		put: func(ctx context.Context, key string, data []byte) error {
			_, err := api.PutObject(ctx, &s3.PutObjectInput{
				Bucket: aws.String(bucket), Key: aws.String(key), Body: bytes.NewReader(data),
			})
			if err != nil {
				return fmt.Errorf("put object: %w", err)
			}

			return nil
		},
		remove: func(ctx context.Context, key string) error {
			_, err := api.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
			if err != nil {
				return fmt.Errorf("delete object: %w", err)
			}

			return nil
		},
		release: transport.CloseIdleConnections,
		env:     awsEnv(),
		connection: "{type: s3, endpoint: " + srv.Endpoint + ", region: " + gopherstack.Region + ", bucket: " + bucket +
			", pathStyle: true, credentials: {type: static, accessKeyId: {fromEnv: FLEET_AK}, " +
			"secretAccessKey: {fromEnv: FLEET_SK}}}",
	})
}
