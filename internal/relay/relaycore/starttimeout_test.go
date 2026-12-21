package relaycore_test

import (
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagdata"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/polling"
	"github.com/blackbirdworks/semaphore/internal/relay/relaycore"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/testhelpers/httpfake"
)

// The start deadline reaches the polling source for a flag source of every connection kind: the source applies it to
// the first request of each of its sources (see the tests of the polling source and of the flag data), whatever the
// store behind the connection is.
func TestNew_EveryFlagSourceKindGetsTheStartDeadline(t *testing.T) {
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
		{name: typeHTTP, sources: byKey, connection: "{type: http, url: \"http://127.0.0.1:1\"}"},
		{
			name:    "github",
			sources: byKey,
			connection: "{type: github, repositorySlug: acme/flags, githubToken: {fromEnv: TOKEN}, " +
				"endpoint: \"http://127.0.0.1:1/api/v3\"}",
		},
		{
			name:    typeGitLab,
			sources: byKey,
			connection: "{type: gitlab, repositorySlug: acme/flags, gitlabToken: {fromEnv: TOKEN}, " +
				"endpoint: \"http://127.0.0.1:1\"}",
		},
		{
			name:    typeBitbucket,
			sources: byKey,
			connection: "{type: bitbucket, repositorySlug: acme/flags, bitbucketToken: {fromEnv: TOKEN}, " +
				"endpoint: \"http://127.0.0.1:1\"}",
		},
		{name: "redis", sources: byPrefix, connection: "{type: redis, addresses: [\"127.0.0.1:1\"]}"},
		{
			name:       "redis sentinel",
			sources:    byPrefix,
			connection: "{type: redis, sentinel: {masterName: m, addresses: [\"127.0.0.1:1\"]}}",
		},
		{
			name:       "valkey sentinel",
			sources:    byPrefix,
			connection: "{type: valkey, sentinel: {masterName: m, addresses: [\"127.0.0.1:1\"]}}",
		},
		{
			name:       "mongodb",
			uri:        closedMongoURI,
			sources:    inFlags,
			connection: "{type: mongodb, database: flags, uri: {fromEnv: STORE_URI}}",
		},
		{
			name:       "postgresql",
			uri:        "postgres://u:" + testsecret.Decode("cA==") + "@127.0.0.1:1/db",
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

			var tuned polling.Config

			deps, _ := newDeps(t, opts)
			deps.TunePolling = func(cfg *polling.Config) { tuned = *cfg }

			doc := "version: 2\nconnections:\n  src: " + tcase.connection + "\n" + tcase.sources

			//idioms:allow wallclock: measures real wall-clock elapsed duration
			begin := time.Now()
			core, err := relaycore.New(t.Context(), parse(t, doc, opts), deps)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, core.Shutdown(t.Context())) })

			_, ok := tuned.Backends["src"]
			require.True(t, ok)
			assert.WithinDuration(t, begin.Add(time.Minute), tuned.StartDeadline, 30*time.Second,
				"the default of one minute, from the build")
		})
	}
}

// A server that never answers does not hold the relay past the start timeout: when it passes, the request of the hung
// source is cancelled, the relay is not ready, and the run ends with the start error that names the source (no secret
// in it). The flag set of the source that answered was served before that.
func TestE2E_StartTimeoutCancelsTheHungSourceAndFailsTheStart(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		fast, slow := httpfake.New(httpfake.ETag), httpfake.New(httpfake.ETag)
		fast.Put("flags/a.yaml", flagsYAML(1))
		fast.Put("sets/one.yaml", []byte(setFileOne))
		slow.Put("flags/b.yaml", flagsYAML(2))
		slow.Put("sets/two.yaml", []byte(setTwo))

		t.Cleanup(slow.Hang())

		opts := secretOptions(map[string]string{httpTokenEnv: httpToken(), hookEnv: hookURL})
		deps, harness := newBubbleDeps(t, opts)
		deps.HTTPTransport = webNet(map[string]http.Handler{"fast.test": fast, "slow.test": slow})

		sources := httpSources("fast", "sets/one.yaml") + httpSources("slow", "sets/two.yaml")
		doc := "version: 2\nstartTimeout: 5s\nconnections:\n  fast:\n" + httpConn("https://fast.test", "") +
			"  slow:\n" + httpConn("https://slow.test", "") + flagTail(sources)

		harness.start(t, parse(t, doc, opts), deps)

		// the bubble clock moves to the deadline when every goroutine waits: the start fails and the run says why
		var startErr *flagdata.StartError

		runErr := <-harness.runDone
		require.ErrorAs(t, runErr, &startErr)
		assert.Equal(t, []string{"slow/sets/two.yaml"}, startErr.Sources)
		require.EqualError(t, runErr, "the start failed: the start timeout is over and a flag source was never read: "+
			"slow/sets/two.yaml; slow/sets/two.yaml: timeout: the read took longer than the start deadline allowed")
		assert.NotContains(t, runErr.Error(), httpToken())

		status := harness.core.Status().FlagSources.Data
		assert.False(t, status.Ready, "a source that was never read keeps the relay not ready")
		assert.True(t, status.StartTimedOut, "the start deadline passed")

		harness.wantServes(t, "key-two", flagruntime.RouteUnknown, nil) // the cut source serves nothing
		harness.wantServes(t, "key-one", flagruntime.RouteFlagSet, 1)   // the source that answered was served before
	})
}

// A store whose LISTING never answers is not an object that the pass can go on without: only the start deadline cuts
// it.
// The relay is not ready when the deadline passes, the run ends with the start error, the status says that the start
// timed out, the hung source is a problem with no address in it, and the source that answered was served before.
func TestE2E_StartTimeoutCutsAHungListingAndSaysSo(t *testing.T) {
	t.Parallel()

	fast := httpfake.New(httpfake.ETag)
	fastSrv := httptest.NewServer(fast)
	t.Cleanup(fastSrv.Close)

	fast.Put("flags/a.yaml", flagsYAML(1))
	fast.Put("sets/one.yaml", []byte(setFileOne))

	// a server that accepts the connection and never answers: the SCAN of the listing hangs
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, listener.Close()) })

	var held sync.WaitGroup

	held.Go(func() {
		for {
			conn, acceptErr := listener.Accept()
			if acceptErr != nil {
				return
			}

			t.Cleanup(func() { assert.NoError(t, conn.Close()) })
		}
	})

	opts := secretOptions(map[string]string{httpTokenEnv: httpToken()})
	deps, harness := newDeps(t, opts)

	doc := "version: 2\nstartTimeout: 5s\nconnections:\n  fast:\n" + httpConn(fastSrv.URL, "") +
		"  slow: {type: redis, addresses: [\"" + listener.Addr().String() + "\"]}\n" +
		quietTail(httpSources("fast", "sets/one.yaml")+"    - {connection: slow, prefix: sets/}\n", "")

	harness.start(t, parse(t, doc, opts), deps)

	statusOf := func() flagdata.Status { return harness.core.Status().FlagSources.Data }

	var runErr error

	select {
	case runErr = <-harness.runDone:
	case <-time.After(waitBound * 2):
		require.FailNow(t, "the start did not fail at the start timeout")
	}

	var startErr *flagdata.StartError

	require.ErrorAs(t, runErr, &startErr)
	assert.Contains(t, runErr.Error(), "slow")
	assert.NotContains(t, runErr.Error(), listener.Addr().String())

	status := statusOf()
	assert.False(t, status.Ready)
	assert.True(t, status.StartTimedOut, "the start deadline cut the listing")

	var found bool

	for _, problem := range status.Incomplete {
		if strings.Contains(problem.Source, "slow") {
			found = true

			assert.NotContains(t, problem.Detail, listener.Addr().String())
		}
	}

	assert.True(t, found, "the hung source is a problem")

	got, route := harness.value("key-one")
	assert.Equal(t, flagruntime.RouteFlagSet, route)
	assert.EqualValues(t, 1, got)
}
