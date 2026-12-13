package relaycore_test

import (
	"net/http"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/relaycore"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/testhelpers/cloudfake"
	"github.com/blackbirdworks/semaphore/testhelpers/memhttp"
)

func countAzureRequests(wire *cloudWire, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Query().Get("comp") == "list":
			wire.lists.Add(1)
		case r.Method == http.MethodHead:
			wire.heads.Add(1)
		case r.Method == http.MethodGet:
			wire.reads.Add(1)
		}

		next.ServeHTTP(w, r)
	})
}

// The flag sources on Azure Blob Storage (the fake of the Blob service, in memory), without and with a prefix on the
// connection: a new flag set file, a changed flag file and a removed flag set file are live after one poll, a poll over
// files that did not change reads no blob, every request is one client span, and the account key is in no span.
func TestE2E_FlagSourcesAzureFake(t *testing.T) {
	t.Parallel()

	table := map[string]prefixCase{
		"no connection prefix": {},
		"a connection prefix":  {prefix: "teams/a"},
	}

	rows(t, table, func(t *testing.T, tt prefixCase) {
		t.Helper()

		backend := cloudfake.NewAzure(tt.prefix)
		wire := &cloudWire{}
		network := memhttp.New()
		network.Handle("azure.test", countAzureRequests(wire, backend))

		conn := "    type: azureBlobStorage\n    accountName: " + cloudfake.AzureAccount + "\n    container: " +
			cloudfake.AzureContainer + "\n    endpoint: " + backend.Endpoint("https://azure.test") +
			"\n    accountKey: {fromEnv: " + azureKeyEnv + "}\n"

		if tt.prefix != "" {
			conn += "    prefix: " + tt.prefix + "\n"
		}

		sink := newSpanSink(t)

		runFlags(t, &flagStore{
			bubble: true,
			tune: func(d *relaycore.Deps) {
				sink.tune(d)
				d.HTTPTransport = network
			},
			env: map[string]string{azureKeyEnv: cloudfake.AzureKey()},
			put: func(key string, data []byte) {
				require.NoError(t, backend.Put(key, data))
			},
			remove: func(key string) {
				require.NoError(t, backend.Delete(key))
			},
			doc: "version: 2\nconnections:\n  src:\n" + conn +
				quietTail("    - {connection: src, prefix: flagsets/}\n", ""),
			after: func(t *testing.T, poll func()) {
				t.Helper()

				lists, reads := wire.lists.Load(), wire.reads.Load()
				assert.Positive(t, reads, "the cold start read the flag set file and the flag file")

				poll()

				assert.Positive(t, wire.lists.Load()-lists, "the round lists")
				sink.assertClientSpans(t, wire, cloudfake.AzureKey(), "SharedKey", "sig=")
				assert.Zero(t, wire.reads.Load()-reads, "no blob is read: no marker moved")
			},
		})
	})
}

// The request limit of a connection on Azure Blob Storage counts the listings and the reads together: a flag set
// whose request is refused keeps what it served, is listed with the reason, and recovers on a later poll; the refusals
// are counted for the connection.
func TestE2E_FlagSourcesAzureRequestLimit(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		backend := cloudfake.NewAzure("")
		network := memhttp.New()
		network.Handle("azure.test", backend)

		clk := &steppedClock{}
		clk.at.Store(clock.Now().UnixNano())

		env := map[string]string{azureKeyEnv: cloudfake.AzureKey()}

		require.NoError(t, backend.Put("flags/a.yaml", flagsYAML(1)))
		require.NoError(t, backend.Put("flagsets/one.yaml", []byte(setFileOne)))

		doc := "version: 2\nconnections:\n  src:\n    type: azureBlobStorage\n" +
			"    accountName: " + cloudfake.AzureAccount + "\n    container: " + cloudfake.AzureContainer +
			"\n    endpoint: " + backend.Endpoint("https://azure.test") +
			"\n    accountKey: {fromEnv: " + azureKeyEnv + "}\n    maxRequestsPerSecond: 5\n" +
			quietTail("    - {connection: src, prefix: flagsets/}\n", "")

		opts := secretOptions(env)
		deps, harness := newBubbleDeps(t, opts)
		deps.HTTPTransport = network
		deps.Now = clk.Now
		harness.start(t, parse(t, doc, opts), deps)
		harness.settle(t)
		harness.awaitGeneration(t, 1)

		harness.wantServes(t, keyOne, flagruntime.RouteFlagSet, 1)

		// a flag file that changes: the pass lists, and the reads that follow are over the limit
		require.NoError(t, backend.Put("flags/a.yaml", flagsYAML(7)))

		for range 3 {
			harness.poll(t)
		}

		status := harness.core.Status()

		require.Len(t, status.RequestLimits, 1)
		assert.Equal(t, relaycore.RequestLimitStatus{
			Connection: "src", MaxPerSecond: 5, Refused: status.RequestLimits[0].Refused,
		}, status.RequestLimits[0])
		assert.Positive(t, status.RequestLimits[0].Refused)
		require.NotEmpty(t, status.FlagSources.Data.Invalid)
		assert.Contains(t, status.FlagSources.Data.Invalid[0].Reason, "request rate limit reached")
		assert.True(t, status.FlagSources.Data.Invalid[0].KeptPrevious)

		harness.wantServes(t, keyOne, flagruntime.RouteFlagSet, 1)

		// a second later the bucket is full again
		clk.Advance(2 * time.Second)
		harness.poll(t)
		harness.awaitGeneration(t, 2)

		harness.wantServes(t, keyOne, flagruntime.RouteFlagSet, 7)
		assert.Empty(t, harness.core.Status().FlagSources.Data.Invalid)
	})
}
