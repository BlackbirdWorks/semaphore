package relaycore_test

import (
	"net"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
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
// source is cancelled and the source reports an error (a problem in the status, no secret in it), the relay is ready,
// the flag set of the source that answered was served before that, and the hung source comes up by its next poll once
// the server answers. The timeout is generous (5 s): the source that answers is served in milliseconds, long before it,
// and the test then waits for the cut by the event of the relay becoming ready, never by a sleep.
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
	opts := secretOptions(map[string]string{httpTokenEnv: httpToken(), hookEnv: hookURL})
	deps, harness := newDeps(t, opts)

	doc := "version: 2\nstartTimeout: 5s\nconnections:\n  fast:\n" + httpConn(fastSrv.URL, "") + "  slow:\n" +
		httpConn(
			slowSrv.URL,
			"",
		) + flagTail(httpSources("fast", "sets/one.yaml")+httpSources("slow", "sets/two.yaml"), "")

	harness.start(t, parse(t, doc, opts), deps)

	// nothing here depends on how fast the runner is: the relay is ready when the deadline passes, the hung source is
	// then a problem, and every flag set that is not behind the hung server is served, at the start or by a later poll
	statusOf := func() flagdata.Status { return harness.core.Status().FlagSources.Data }

	require.Eventually(t, func() bool { return statusOf().Ready }, waitBound*2, 10*time.Millisecond)

	// the flag set file of the hung source was never served: it is left out, its own problem in the status (the
	// source is not incomplete, so nothing else of it is held). Ready and the problem are two facts: the cut request
	// ends a moment after the relay is ready, so the test waits for the problem it asserts
	slowProblemOf := func() *flagdata.Problem {
		for _, problem := range statusOf().Invalid {
			if strings.Contains(problem.File, "two.yaml") {
				return &problem
			}
		}

		return nil
	}

	require.Eventually(t, func() bool { return slowProblemOf() != nil }, waitBound*2, 10*time.Millisecond,
		"the flag set file of the hung source is a problem")

	slowProblem := slowProblemOf()
	require.NotNil(t, slowProblem)
	assert.Equal(t, flagdata.ProblemUnreadable, slowProblem.Kind, "the cut request is an unreadable file")
	assert.NotContains(t, slowProblem.Reason, httpToken())
	assert.Empty(t, statusOf().Incomplete, "the source is complete: only the file is a problem")
	assert.True(t, statusOf().StartTimedOut, "the start deadline passed")

	_, route := harness.value("key-two")
	assert.Equal(t, flagruntime.RouteUnknown, route, "the cut source serves nothing yet")

	// the server answers: the normal polls bring every flag set up, with no restart
	release()

	served := func() bool {
		_, one := harness.value("key-one")
		_, two := harness.value("key-two")

		return one == flagruntime.RouteFlagSet && two == flagruntime.RouteFlagSet && len(statusOf().Incomplete) == 0
	}

	for range 5 {
		if served() {
			break
		}

		harness.poll(t)
	}

	require.Eventually(t, served, waitBound*2, 10*time.Millisecond)

	got, _ := harness.value("key-one")
	assert.EqualValues(t, 1, got)

	got, _ = harness.value("key-two")
	assert.EqualValues(t, 2, got)
	assert.True(t, statusOf().StartTimedOut, "sticky: the start deadline passed")
}

// A store whose LISTING never answers is not an object that the pass can go on without: only the start deadline cuts
// it.
// The relay is ready when the deadline passes, the status says that the start timed out, the hung source is a problem
// with no address in it, and the source that answered was served before.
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

	hookURL, _ := hookServer(t)
	opts := secretOptions(map[string]string{httpTokenEnv: httpToken(), hookEnv: hookURL})
	deps, harness := newDeps(t, opts)

	doc := "version: 2\nstartTimeout: 5s\nconnections:\n  fast:\n" + httpConn(fastSrv.URL, "") +
		"  slow: {type: redis, addresses: [\"" + listener.Addr().String() + "\"]}\n" +
		flagTail(httpSources("fast", "sets/one.yaml")+"    - {connection: slow, prefix: sets/}\n", "")

	harness.start(t, parse(t, doc, opts), deps)

	statusOf := func() flagdata.Status { return harness.core.Status().FlagSources.Data }

	require.Eventually(t, func() bool { return statusOf().Ready }, waitBound*2, 10*time.Millisecond)

	status := statusOf()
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
