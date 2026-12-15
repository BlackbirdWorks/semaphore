package relaycore_test

import (
	"context"
	"runtime/pprof"
	"testing"
	"time"

	"github.com/fsouza/fake-gcs-server/fakestorage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/relaycore"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/dialtest"
	"github.com/blackbirdworks/semaphore/testhelpers/valkeyfake"
)

// A core that served flags (the polling lanes, the reads, the connections, the segment loops, the usage exporter) and
// is reloaded and shut down by its context leaves no goroutine behind.
func TestLifecycle_ShutdownLeavesNoGoroutine(t *testing.T) {
	t.Parallel()

	const segmentsKey = "segments" + "/s.yaml"

	const segmentsFile = "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n" +
		"  - {name: beta, connection: audiences, mode: lookup, key: seg:beta,\n" +
		"     version: {key: seg:beta:version, interval: 1s}}\n" +
		"  - {name: snap, connection: audiences, mode: snapshot, key: seg:snap,\n" +
		"     version: {key: seg:snap:version, interval: 1s}}\n"

	const targetingFlag = flagName + ":\n  variations: {on: 1, off: 0}\n  targeting:\n" +
		"    - {name: m, query: 'targetingKey in segment(\"beta\") or targetingKey in segment(\"snap\")', variation: on}\n" +
		"  defaultRule: {variation: off}\n  trackEvents: true\n"

	tests := []struct {
		start func(t *testing.T) (doc string, tune func(*relaycore.Deps))
		name  string
	}{
		{
			name: "valkey flag source",
			start: func(t *testing.T) (string, func(*relaycore.Deps)) {
				t.Helper()

				stub := dialtest.StartStub(t, nil, nil)
				stub.Put("flags/a.yaml", string(flagsYAML(1)))
				stub.Put("flagsets/one.yaml", setFileOne)

				return "version: 2\nconnections:\n  src:\n    type: valkey\n    addresses: [\"" + stub.Address() + "\"]\n" +
					"    maxRequestsPerSecond: 1000\n" + quietTail(
					"    - {connection: src, prefix: flagsets/}\n",
					"",
				), nil
			},
		},
		{
			name: "object store flag files, lookup and snapshot segments, usage exporter",
			start: func(t *testing.T) (string, func(*relaycore.Deps)) {
				t.Helper()

				server, err := fakestorage.NewServerWithOptions(fakestorage.Options{NoListener: true})
				require.NoError(t, err)
				t.Cleanup(server.Stop)

				server.CreateBucketWithOpts(fakestorage.CreateBucketOpts{Name: gcsFlagBucket})

				for name, content := range map[string]string{
					"flags/a.yaml": targetingFlag,
					segmentsKey:    segmentsFile,
					"flagsets/one.yaml": "name: one\napiKeys: [key-one]\nflags:\n  - {key: flags/a.yaml}\n" +
						"segments:\n  - {key: " + segmentsKey + "}\n",
				} {
					server.CreateObject(fakestorage.Object{
						BucketName: gcsFlagBucket, Name: name, Content: []byte(content),
						Updated: time.Unix(1_700_000_000, 0).UTC(),
					})
				}

				audiences := dialtest.StartStub(t, nil, nil)
				audiences.PutSet("seg:beta", "user")
				audiences.PutSet("seg:snap", "someone-else")
				audiences.Put("seg:beta:version", "1")
				audiences.Put("seg:snap:version", "1")

				usage := valkeyfake.Start(t, func() time.Time { return time.Date(2026, 12, 14, 0, 0, 0, 0, time.UTC) })

				doc := "version: 2\nconnections:\n  src: {type: googleStorage, bucket: " + gcsFlagBucket +
					", endpoint: \"https://gcs.test/storage/v1/\"}\n" +
					"  audiences: {type: valkey, addresses: [\"" + audiences.Address() + "\"], maxRequestsPerSecond: 1000}\n" +
					"  usagestore: {type: valkey, addresses: [\"" + usage.Addr() + "\"], forceSingleClient: true}\n" +
					quietTail("    - {connection: src, prefix: flagsets/}\n", "") +
					"  usage: {kind: valkey, connection: usagestore, eventType: usage, flushInterval: 1h}\n"

				return doc, func(d *relaycore.Deps) { d.HTTPTransport = server.HTTPClient().Transport }
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			doc, tune := tt.start(t)
			opts := secretOptions(nil)
			label := t.Name()

			// the goroutines the test starts carry the label; the test goroutine gives its label back before the check
			pprof.SetGoroutineLabels(pprof.WithLabels(t.Context(), pprof.Labels(labelKey, label)))

			harness := startFlags(t, doc, opts, &flagStore{tune: tune})
			harness.awaitGeneration(t, 1)

			// the generation says the flags are applied, not that the segment stores are connected and read: until they
			// are, the flag answers by its default, so the value is what the test waits for
			require.Eventually(t, func() bool {
				got, route := harness.value(keyOne)

				return route == flagruntime.RouteFlagSet && assert.ObjectsAreEqualValues(1, got)
			}, waitBound, time.Millisecond, "the flag is served with its segments")
			harness.wantServes(t, keyOne, flagruntime.RouteFlagSet, 1)

			value, route := harness.value(keyOne)
			assert.Equal(t, flagruntime.RouteFlagSet, route)
			assert.NotNil(t, value)

			assert.NotEmpty(t, goroutinesLabelled(labelKey, label), "the label reaches the goroutines of the core")

			// a reload of the same file and a poll, then the stop
			require.NoError(t, harness.core.Reload(parse(t, doc, opts)))
			harness.poll(t)

			harness.cancel()

			stop, cancel := context.WithTimeout(t.Context(), waitBound)
			defer cancel()

			require.NoError(t, harness.core.Shutdown(stop))

			// the test goroutine itself no longer carries the label
			pprof.SetGoroutineLabels(t.Context())

			assert.Empty(t, settledGoroutines(label))
		})
	}
}
