//go:build docker

package relaycore_test

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/relaycore"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/testhelpers/gopherstack"
)

// steppedClock is the clock of the request limits: it moves when the test moves it.
type steppedClock struct{ at atomic.Int64 }

func (c *steppedClock) Now() time.Time { return time.Unix(0, c.at.Load()).UTC() }

func (c *steppedClock) Advance(d time.Duration) { c.at.Add(int64(d)) }

// The request limit of a connection on an S3 bucket: a flag set whose request is refused keeps what it served, is
// listed with the reason, and recovers on a later poll; the refusals are counted for the connection. Without a limit
// there is no limiter and nothing is refused.
func TestE2E_DirectS3RequestLimit(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		limit string
		// wantRefused tells that polls over the limit refuse requests
		wantRefused bool
	}{
		{name: "a low limit refuses and recovers", limit: "    maxRequestsPerSecond: 4\n", wantRefused: true},
		{name: "no limit is no limiter"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := gopherstack.Connect(t)
			bucket := srv.CreateBucket(t, "limit")
			clk := &steppedClock{}
			clk.at.Store(clock.Now().UnixNano())

			hookURL, _ := hookServer(t)
			env := map[string]string{"AK": gopherstack.AccessKey, "SK": gopherstack.SecretKey, hookEnv: hookURL}

			srv.PutObject(t, bucket, "flags/a.yaml", flagsYAML(1))
			srv.PutObject(t, bucket, "flagsets/one.yaml", []byte(setFileOne))

			doc := "version: 2\nconnections:\n  src:\n    type: s3\n    endpoint: " + srv.Endpoint +
				"\n    region: " + gopherstack.Region + "\n    bucket: " + bucket + "\n    pathStyle: true\n" +
				"    credentials:\n      type: static\n      accessKeyId: {fromEnv: AK}\n" +
				"      secretAccessKey: {fromEnv: SK}\n" + tt.limit +
				directTail("    - {connection: src, prefix: flagsets/}\n", "")

			opts := secretOptions(env)
			cfg := parse(t, doc, opts)
			deps, harness := newDeps(t, opts)
			deps.Now = clk.Now
			harness.start(t, cfg, deps)
			harness.settle(t)
			harness.awaitGeneration(t, 1)

			// the first round: one list and two reads, inside the burst of four
			got, _ := harness.value("key-one")
			assert.EqualValues(t, 1, got)

			// a poll that changes the flag file: the list is allowed, the reads that follow are over the limit
			srv.PutObject(t, bucket, "flags/a.yaml", flagsYAML(7))

			for range 3 {
				harness.poll(t)
			}

			status := harness.core.Status()
			require.NotNil(t, status.Direct)

			if !tt.wantRefused {
				assert.Empty(t, status.RequestLimits, "no limit, no limiter")
				assert.Empty(t, status.Direct.Invalid)
				harness.awaitGeneration(t, 2)

				got, _ = harness.value("key-one")
				assert.EqualValues(t, 7, got)

				return
			}

			require.Len(t, status.RequestLimits, 1)
			assert.Equal(t, relaycore.RequestLimitStatus{
				Connection: "src", MaxPerSecond: 4, Refused: status.RequestLimits[0].Refused,
			}, status.RequestLimits[0])
			assert.Positive(t, status.RequestLimits[0].Refused)
			require.NotEmpty(t, status.Direct.Invalid)
			assert.Contains(t, status.Direct.Invalid[0].File, "one.yaml")
			assert.Contains(t, status.Direct.Invalid[0].Reason, "request rate limit reached")
			assert.True(t, status.Direct.Invalid[0].KeptPrevious)

			got, _ = harness.value("key-one")
			assert.EqualValues(t, 1, got, "what was served stays while the requests are refused")

			// a second later the bucket is full again
			clk.Advance(2 * time.Second)
			harness.poll(t)
			harness.awaitGeneration(t, 2)

			got, _ = harness.value("key-one")
			assert.EqualValues(t, 7, got)
			assert.Empty(t, harness.core.Status().Direct.Invalid)
		})
	}
}
