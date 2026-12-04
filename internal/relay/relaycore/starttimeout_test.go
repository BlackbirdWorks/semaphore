package relaycore_test

import (
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/startstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/polling"
	"github.com/blackbirdworks/semaphore/internal/relay/relaycore"
	"github.com/blackbirdworks/semaphore/testhelpers/httpfake"
)

// The first pull of a flag source of every connection kind goes through the start bound: the store the change source
// reads is the one that carries the start deadline, and so is its lister when the kind has one.
func TestNew_EveryFlagSourceKindCarriesTheStartBound(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()

	const (
		byPrefix = "flagSets:\n  sources:\n    - {connection: src, prefix: sets/}\n"
		byKey    = "flagSets:\n  sources:\n    - {connection: src, key: sets.yaml}\n"
		inFlags  = "flags:\n  sources:\n    - {connection: src, key: sets.json}\n"
	)

	tests := []struct {
		name       string
		connection string
		sources    string
		uri        string
	}{
		{name: "file", sources: byPrefix, connection: "{type: file, path: " + dir + "}"},
		{name: "s3", sources: byPrefix, connection: "{type: s3, region: us-east-1, bucket: flags}"},
		{name: "http", sources: byKey, connection: "{type: http, url: \"http://127.0.0.1:1\"}"},
		{
			name:    "github",
			sources: byKey,
			connection: "{type: github, repositorySlug: acme/flags, githubToken: {fromEnv: TOKEN}, " +
				"endpoint: \"http://127.0.0.1:1/api/v3\"}",
		},
		{
			name:    "gitlab",
			sources: byKey,
			connection: "{type: gitlab, repositorySlug: acme/flags, gitlabToken: {fromEnv: TOKEN}, " +
				"endpoint: \"http://127.0.0.1:1\"}",
		},
		{
			name:    "bitbucket",
			sources: byKey,
			connection: "{type: bitbucket, repositorySlug: acme/flags, bitbucketToken: {fromEnv: TOKEN}, " +
				"endpoint: \"http://127.0.0.1:1\"}",
		},
		{name: "redis", sources: byPrefix, connection: "{type: redis, addresses: [\"127.0.0.1:1\"]}"},
		{
			name:       "mongodb",
			uri:        "mongodb://127.0.0.1:1",
			sources:    inFlags,
			connection: "{type: mongodb, database: flags, uri: {fromEnv: STORE_URI}}",
		},
		{
			name:       "postgresql",
			uri:        "postgres://u:p@127.0.0.1:1/db",
			sources:    inFlags,
			connection: "{type: postgresql, uri: {fromEnv: STORE_URI}}",
		},
		{
			name:    "dynamodb",
			sources: inFlags,
			connection: "{type: dynamodb, region: us-east-1, endpoint: \"http://127.0.0.1:1\", " +
				"credentials: {type: static, accessKeyId: {fromEnv: TOKEN}, secretAccessKey: {fromEnv: TOKEN}}}",
		},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			opts := secretOptions(map[string]string{"TOKEN": "t", "STORE_URI": tcase.uri})

			var backends map[string]polling.Backend

			deps, _ := newDeps(t, opts)
			deps.TunePolling = func(cfg *polling.Config) { backends = cfg.Backends }

			doc := "version: 2\nconnections:\n  src: " + tcase.connection + "\n" + tcase.sources

			core, err := relaycore.New(t.Context(), parse(t, doc, opts), deps)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, core.Shutdown(t.Context())) })

			backend, ok := backends["src"]
			require.True(t, ok)
			assert.IsType(t, &startstore.Store{}, backend.Store)

			if backend.Lister != nil {
				assert.IsType(t, &startstore.Lister{}, backend.Lister)
			}
		})
	}
}

// A server that never answers does not hold the relay past the start timeout: when it passes, the request of the hung
// source is cancelled and the source reports an error (a problem in the status, no secret in it), the relay is ready,
// the flag set of the source that answered was served before that, and the hung source comes up by its next poll once
// the server answers. The timeout is short on purpose: the expiry is certain, and nothing is waited for by sleep.
func TestE2E_StartTimeoutCancelsTheHungSourceAndItComesUpLater(t *testing.T) {
	t.Parallel()

	fast, slow := httpfake.New(httpfake.ETag), httpfake.New(httpfake.ETag)
	fastSrv, slowSrv := httptest.NewServer(fast), httptest.NewServer(slow)
	t.Cleanup(fastSrv.Close)
	t.Cleanup(slowSrv.Close)

	fast.Put("flags/a.yaml", flagsYAML(1))
	fast.Put("sets/one.yaml", []byte(setFileOne))
	slow.Put("flags/b.yaml", flagsYAML(2))
	slow.Put("sets/two.yaml", []byte(setTwo))

	release := slow.Hang()
	t.Cleanup(release)

	hookURL, _ := hookServer(t)
	opts := secretOptions(map[string]string{httpTokenEnv: httpToken, hookEnv: hookURL})
	deps, harness := newDeps(t, opts)

	doc := "version: 2\nstartTimeout: 300ms\nconnections:\n  fast:\n" + httpConn(fastSrv.URL, "") + "  slow:\n" +
		httpConn(
			slowSrv.URL,
			"",
		) + flagTail(httpSources("fast", "sets/one.yaml")+httpSources("slow", "sets/two.yaml"), "")

	harness.start(t, parse(t, doc, opts), deps)
	harness.settle(t)
	harness.awaitFirstPull(t)

	status := harness.core.Status().FlagSources
	assert.True(t, status.Data.Ready, "the start timeout made the relay ready")

	require.Len(t, status.Data.Incomplete, 1)
	assert.Contains(t, status.Data.Incomplete[0].Source, "slow")
	assert.NotContains(t, status.Data.Incomplete[0].Detail, httpToken)

	got, route := harness.value("key-one")
	assert.Equal(t, flagruntime.RouteFlagSet, route, "the source that answered is served")
	assert.EqualValues(t, 1, got)

	_, route = harness.value("key-two")
	assert.Equal(t, flagruntime.RouteUnknown, route, "the cancelled source serves nothing yet")

	// the server answers: the normal poll brings the flag set up, with no restart
	release()
	harness.poll(t)
	harness.awaitGeneration(t, status.Data.Generation+1)

	got, route = harness.value("key-two")
	assert.Equal(t, flagruntime.RouteFlagSet, route)
	assert.EqualValues(t, 2, got)
	assert.Empty(t, harness.core.Status().FlagSources.Data.Incomplete)
}
