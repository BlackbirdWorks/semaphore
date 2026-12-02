package relaycore_test

import (
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/relaycore"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/testhelpers/cloudfake"
)

// The flag sources on Azure Blob Storage (the fake of the Blob service, in process), without and with a prefix on the
// connection: a new flag set file, a changed flag file and a removed flag set file are live after one poll, a poll over
// files that did not change reads no blob, every request is one client span, and the account key is in no span.
func TestE2E_FlagSourcesAzureFake(t *testing.T) {
	t.Parallel()

	for _, tt := range prefixCases() {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			backend := cloudfake.NewAzure(tt.prefix)
			srv := httptest.NewServer(backend)
			t.Cleanup(srv.Close)

			wire := startCloudWire(t, srv.URL)
			conn := "    type: azureBlobStorage\n    accountName: " + cloudfake.AzureAccount + "\n    container: " +
				cloudfake.AzureContainer + "\n    endpoint: " + backend.Endpoint(wire.URL) +
				"\n    accountKey: {fromEnv: " + azureKeyEnv + "}\n"

			if tt.prefix != "" {
				conn += "    prefix: " + tt.prefix + "\n"
			}

			sink := newSpanSink(t)

			runFlags(t, &flagStore{
				tune: sink.tune,
				env:  map[string]string{azureKeyEnv: cloudfake.AzureKey()},
				put: func(key string, data []byte) {
					require.NoError(t, backend.Put(key, data))
				},
				remove: func(key string) {
					require.NoError(t, backend.Delete(key))
				},
				doc: "version: 2\nconnections:\n  src:\n" + conn +
					flagTail("    - {connection: src, prefix: flagsets/}\n", ""),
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
}

// The request limit of a connection on Azure Blob Storage counts the listings and the reads together: a flag set
// whose request is refused keeps what it served, is listed with the reason, and recovers on a later poll; the refusals
// are counted for the connection.
func TestE2E_FlagSourcesAzureRequestLimit(t *testing.T) {
	t.Parallel()

	backend := cloudfake.NewAzure("")
	srv := httptest.NewServer(backend)
	t.Cleanup(srv.Close)

	clk := &steppedClock{}
	clk.at.Store(clock.Now().UnixNano())

	hookURL, _ := hookServer(t)
	env := map[string]string{azureKeyEnv: cloudfake.AzureKey(), hookEnv: hookURL}

	require.NoError(t, backend.Put("flags/a.yaml", flagsYAML(1)))
	require.NoError(t, backend.Put("flagsets/one.yaml", []byte(setFileOne)))

	doc := "version: 2\nconnections:\n  src:\n    type: azureBlobStorage\n    accountName: " + cloudfake.AzureAccount +
		"\n    container: " + cloudfake.AzureContainer + "\n    endpoint: " + backend.Endpoint(srv.URL) +
		"\n    accountKey: {fromEnv: " + azureKeyEnv + "}\n    maxRequestsPerSecond: 5\n" +
		flagTail("    - {connection: src, prefix: flagsets/}\n", "")

	opts := secretOptions(env)
	deps, harness := newDeps(t, opts)
	deps.Now = clk.Now
	harness.start(t, parse(t, doc, opts), deps)
	harness.settle(t)
	harness.awaitGeneration(t, 1)

	got, _ := harness.value("key-one")
	assert.EqualValues(t, 1, got)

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

	got, _ = harness.value("key-one")
	assert.EqualValues(t, 1, got, "what was served stays while the requests are refused")

	// a second later the bucket is full again
	clk.Advance(2 * time.Second)
	harness.poll(t)
	harness.awaitGeneration(t, 2)

	got, _ = harness.value("key-one")
	assert.EqualValues(t, 7, got)
	assert.Empty(t, harness.core.Status().FlagSources.Data.Invalid)
}
