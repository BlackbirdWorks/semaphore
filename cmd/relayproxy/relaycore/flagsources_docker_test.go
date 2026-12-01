//go:build docker

package relaycore_test

import (
	"errors"
	"net/http"
	"sync/atomic"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/relaycore"
	"github.com/blackbirdworks/semaphore/internal/connection"
	"github.com/blackbirdworks/semaphore/testhelpers/gopherstack"
)

// requestCounter counts the requests of the relay to the store, by kind.
type requestCounter struct {
	lists, heads, gets, conditional atomic.Int64
}

func (c *requestCounter) RoundTrip(req *http.Request) (*http.Response, error) {
	switch {
	case req.Method == http.MethodGet && req.URL.Query().Get("list-type") == "2":
		c.lists.Add(1)
	case req.Method == http.MethodHead:
		c.heads.Add(1)
	case req.Method == http.MethodGet:
		c.gets.Add(1)

		if req.Header.Get("If-None-Match") != "" {
			c.conditional.Add(1)
		}
	}

	return http.DefaultTransport.RoundTrip(req)
}

// The relay on a gopherstack bucket: it finds the flag set files with one list a round, asks the one flag file they
// name with a HEAD, and reads only the objects that changed.
func TestE2E_FlagSourcesS3(t *testing.T) {
	t.Parallel()

	srv := gopherstack.Connect(t)
	bucket := srv.CreateBucket(t, "direct")
	wire := &requestCounter{}

	doc := "version: 2\nconnections:\n  src:\n    type: s3\n    endpoint: " + srv.Endpoint +
		"\n    region: " + gopherstack.Region + "\n    bucket: " + bucket + "\n    pathStyle: true\n" +
		"    credentials:\n      type: static\n      accessKeyId: {fromEnv: AK}\n" +
		"      secretAccessKey: {fromEnv: SK}\n" + flagTail("    - {connection: src, prefix: flagsets/}\n", "")

	store := &flagStore{
		env: map[string]string{"AK": gopherstack.AccessKey, "SK": gopherstack.SecretKey},
		put: func(key string, data []byte) { srv.PutObject(t, bucket, key, data) },
		remove: func(key string) {
			_, err := srv.S3Client(t).DeleteObject(t.Context(), &s3.DeleteObjectInput{
				Bucket: aws.String(bucket), Key: aws.String(key),
			})
			require.NoError(t, err)
		},
		doc: doc,
		tune: func(d *relaycore.Deps) {
			d.Connection = append(d.Connection, connection.WithRoundTripper(wire))
		},
		after: func(t *testing.T, poll func()) {
			t.Helper()

			// an unchanged round: one list of the source and one HEAD of the single flag file the flag set names, and no read
			lists, heads, gets, cond := wire.lists.Load(), wire.heads.Load(), wire.gets.Load(), wire.conditional.Load()

			poll()

			assert.EqualValues(t, 1, wire.lists.Load()-lists, "a list of the source a round")
			assert.EqualValues(t, 1, wire.heads.Load()-heads, "a HEAD of the flag file a round, not a list")
			assert.Zero(t, wire.gets.Load()-gets, "no read: the markers of the listings did not move")
			assert.Zero(t, wire.conditional.Load()-cond, "no conditional read either")
		},
	}

	runFlags(t, store)
}

var errStoreDown = errors.New("the store is down")

// outage is a round tripper that can make the emulator unreachable.
type outage struct {
	down atomic.Bool
}

func (o *outage) RoundTrip(req *http.Request) (*http.Response, error) {
	if o.down.Load() {
		return nil, errStoreDown
	}

	return http.DefaultTransport.RoundTrip(req)
}

// A restart with the bucket unreachable serves the state of the last run, and the generation goes on from it.
func TestE2E_FlagSourcesS3Restart(t *testing.T) {
	t.Parallel()

	srv := gopherstack.Connect(t)
	bucket := srv.CreateBucket(t, "restart")
	wire := &outage{}

	doc := "version: 2\nconnections:\n  src:\n    type: s3\n    endpoint: " + srv.Endpoint +
		"\n    region: " + gopherstack.Region + "\n    bucket: " + bucket + "\n    pathStyle: true\n" +
		"    credentials:\n      type: static\n      accessKeyId: {fromEnv: AK}\n" +
		"      secretAccessKey: {fromEnv: SK}\n    retry: {maxAttempts: 1}\n" +
		flagTail("    - {connection: src, prefix: flagsets/}\n", t.TempDir())

	runFlagsRestart(t, &flagsRestart{
		store: &flagStore{
			env: map[string]string{"AK": gopherstack.AccessKey, "SK": gopherstack.SecretKey},
			put: func(key string, data []byte) { srv.PutObject(t, bucket, key, data) },
			doc: doc,
			tune: func(d *relaycore.Deps) {
				d.Connection = append(d.Connection, connection.WithRoundTripper(wire))
			},
		},
		down: func() { wire.down.Store(true) },
		up:   func() { wire.down.Store(false) },
	})
}
