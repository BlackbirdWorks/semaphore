package relaycore_test

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/fsouza/fake-gcs-server/fakestorage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/relaycore"
)

const gcsFlagBucket = "flags"

type gcsWire struct {
	*cloudWire

	next http.RoundTripper
}

func (w *gcsWire) RoundTrip(r *http.Request) (*http.Response, error) {
	switch {
	case strings.HasSuffix(r.URL.Path, "/o"):
		w.lists.Add(1)
	case r.Method == http.MethodHead:
		w.heads.Add(1)
	case r.Method == http.MethodGet:
		w.reads.Add(1)
	}

	resp, err := w.next.RoundTrip(r)
	if err != nil {
		return nil, fmt.Errorf("gcs round trip: %w", err)
	}

	return resp, nil
}

// The flag sources on Google Cloud Storage (fake-gcs-server, in memory), without and with a prefix on the connection:
// a new flag set file, a changed flag file and a removed flag set file are live after one poll, and a poll over files
// that did not change reads no object.
func TestE2E_FlagSourcesGCS(t *testing.T) {
	t.Parallel()

	for _, tt := range prefixCases() {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				server, err := fakestorage.NewServerWithOptions(fakestorage.Options{NoListener: true})
				require.NoError(t, err)
				t.Cleanup(server.Stop)

				server.CreateBucketWithOpts(fakestorage.CreateBucketOpts{Name: gcsFlagBucket})

				wire := &gcsWire{cloudWire: &cloudWire{}, next: server.HTTPClient().Transport}
				below := func(key string) string { return key }

				conn := "    type: googleStorage\n    bucket: " + gcsFlagBucket + "\n" +
					"    endpoint: https://gcs.test/storage/v1/\n"

				if tt.prefix != "" {
					conn += "    prefix: " + tt.prefix + "\n"
					below = func(key string) string { return tt.prefix + "/" + key }
				}

				sink := newSpanSink(t)

				var writes atomic.Int64

				runFlags(t, &flagStore{
					bubble: true,
					tune: func(d *relaycore.Deps) {
						sink.tune(d)
						d.HTTPTransport = wire
					},
					env: map[string]string{},
					put: func(key string, data []byte) {
						seq := writes.Add(1)
						server.CreateObject(fakestorage.Object{
							BucketName: gcsFlagBucket,
							Name:       below(key),
							Generation: seq,
							Updated:    time.Unix(1_700_000_000+seq, 0).UTC(),
							Content:    data,
						})
					},
					remove: func(key string) {
						require.NoError(
							t,
							server.Client().Bucket(gcsFlagBucket).Object(below(key)).Delete(context.Background()),
						)
					},
					doc: "version: 2\nconnections:\n  src:\n" + conn +
						quietTail("    - {connection: src, prefix: flagsets/}\n", ""),
					after: func(t *testing.T, poll func()) {
						t.Helper()

						lists, reads := wire.lists.Load(), wire.reads.Load()
						assert.Positive(t, reads, "the cold start read the flag set file and the flag file")

						poll()

						assert.Positive(t, wire.lists.Load()-lists, "the round lists")
						sink.assertClientSpans(t, wire.cloudWire)
						assert.Zero(t, wire.reads.Load()-reads, "no object is read: no marker moved")
					},
				})
			})
		})
	}
}
