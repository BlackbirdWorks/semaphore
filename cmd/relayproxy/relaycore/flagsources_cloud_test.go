package relaycore_test

import (
	"context"
	"testing"

	"github.com/fsouza/fake-gcs-server/fakestorage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const gcsFlagBucket = "flags"

// The flag sources on Google Cloud Storage (fake-gcs-server, in process), without and with a prefix on the connection:
// a new flag set file, a changed flag file and a removed flag set file are live after one poll, and a poll over files
// that did not change reads no object.
func TestE2E_FlagSourcesGCS(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		prefix string
	}{
		{name: "no connection prefix"},
		{name: "a connection prefix", prefix: "teams/a"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			server, err := fakestorage.NewServerWithOptions(
				fakestorage.Options{Scheme: "http", Host: "127.0.0.1", NoListener: false},
			)
			require.NoError(t, err)
			t.Cleanup(server.Stop)

			server.CreateBucketWithOpts(fakestorage.CreateBucketOpts{Name: gcsFlagBucket})

			wire := startCloudWire(t, server.URL())
			below := func(key string) string { return key }

			conn := "    type: googleStorage\n    bucket: " + gcsFlagBucket + "\n    endpoint: " + wire.URL + "/storage/v1/\n"

			if tt.prefix != "" {
				conn += "    prefix: " + tt.prefix + "\n"
				below = func(key string) string { return tt.prefix + "/" + key }
			}

			sink := newSpanSink(t)

			runFlags(t, &flagStore{
				tune: sink.tune,
				env:  map[string]string{},
				put: func(key string, data []byte) {
					server.CreateObject(fakestorage.Object{BucketName: gcsFlagBucket, Name: below(key), Content: data})
				},
				remove: func(key string) {
					require.NoError(
						t,
						server.Client().Bucket(gcsFlagBucket).Object(below(key)).Delete(context.Background()),
					)
				},
				doc: "version: 2\nconnections:\n  src:\n" + conn +
					flagTail("    - {connection: src, prefix: flagsets/}\n", ""),
				after: func(t *testing.T, poll func()) {
					t.Helper()

					lists, reads := wire.lists.Load(), wire.reads.Load()
					assert.Positive(t, reads, "the cold start read the flag set file and the flag file")

					poll()

					assert.Positive(t, wire.lists.Load()-lists, "the round lists")
					sink.assertClientSpans(t, wire)
					assert.Zero(t, wire.reads.Load()-reads, "no object is read: no marker moved")
				},
			})
		})
	}
}
