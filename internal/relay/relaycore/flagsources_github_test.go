package relaycore_test

import (
	"errors"
	"net/http"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	semconv "go.opentelemetry.io/otel/semconv/v1.40.0"

	"github.com/blackbirdworks/semaphore/internal/relay/flagdata"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/relaycore"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/testhelpers/githubfake"
	"github.com/blackbirdworks/semaphore/testhelpers/httpfake"
)

const (
	githubTokenEnv = "GH_TOKEN"
)

// ghOrigin is the address of the GitHub Enterprise Server of the tests.
const ghOrigin = "https://gh.test"

// githubConn is the body of a github connection named by the tests, on a GitHub Enterprise Server address.
func githubConn(address, more string) string {
	return "    type: github\n    repositorySlug: acme/flags\n    endpoint: " + address + "/api/v3\n" +
		"    githubToken: {fromEnv: " + githubTokenEnv + "}\n" + more
}

// The flag sources on a GitHub repository: a flag set file that appears and a changed flag file are live after one
// poll; a poll over files that did not change is answered 304 for every file and downloads nothing; a flag set file
// that is away keeps its flags and follows when it is back; every request is one client span below a pass, the
// requests went to the configured endpoint only, and the token is in no span.
func TestE2E_FlagSourcesGitHub(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		fake := githubfake.New("/api/v3", "acme/flags", "main")
		fake.RequireToken(githubToken())

		fake.Put("flags/a.yaml", flagsYAML(1))
		fake.Put("flags/b.yaml", flagsYAML(2))
		fake.Put("flagsets/one.yaml", []byte(setFileOne))

		opts := secretOptions(map[string]string{githubTokenEnv: githubToken(), hookEnv: hookURL})
		sink := newSpanSink(t)
		deps, harness := newBubbleDeps(t, opts)
		sink.tune(deps)
		deps.HTTPTransport = webNet(map[string]http.Handler{hostGitHub: fake})

		doc := "version: 2\nconnections:\n  repo:\n" + githubConn(ghOrigin, "") +
			flagTail(httpSources("repo", "flagsets/one.yaml", "flagsets/two.yaml"))

		harness.start(t, parse(t, doc, opts), deps)
		harness.settle(t)
		first := harness.awaitFirstPull(t)

		harness.wantServes(t, "key-one", flagruntime.RouteFlagSet, 1)
		harness.wantServes(t, "key-two", flagruntime.RouteUnknown, nil) // the second flag set file is not there yet

		// an unchanged poll: only the 304 of the files that are there, and the 404 of the one that is not
		before, gen := fake.Counts(), generation(harness)

		harness.poll(t)

		after := fake.Counts()
		assert.Positive(t, after.NotModified-before.NotModified)
		assert.Zero(t, after.Bodies-before.Bodies, "no file is downloaded")
		assert.Equal(t, gen, generation(harness), "nothing changed: no generation is built")

		// a changed flag file
		fake.Put("flags/a.yaml", flagsYAML(10))
		harness.poll(t)
		harness.awaitGeneration(t, first+1)

		harness.wantServes(t, "key-one", flagruntime.RouteFlagSet, 10)

		// a flag set file that was a 404 appears
		fake.Put("flagsets/two.yaml", []byte(setTwo))
		harness.poll(t)
		harness.awaitGeneration(t, first+2)

		harness.wantServes(t, "key-two", flagruntime.RouteFlagSet, 2)

		// a flag set file that is away keeps its flags, and the status shows the problem
		gen = generation(harness)

		fake.Delete("flagsets/one.yaml")
		harness.poll(t)

		harness.wantServes(t, "key-one", flagruntime.RouteFlagSet, 10)
		assert.Equal(t, gen, generation(harness), "no generation is built for a problem")
		assert.Equal(t, []flagdata.Problem{{
			File: "repo/flagsets/one.yaml", Reason: problemKept,
			Kind: flagdata.ProblemUnreadable, KeptPrevious: true,
		}}, harness.invalid())

		fake.Put("flagsets/one.yaml", []byte(setFileOne))
		harness.poll(t)
		assert.Empty(t, harness.invalid())

		sink.assertClientSpanCount(t, fake.Counts().Requests, githubToken())
		assertGitHubURLs(t, sink, ghOrigin)
	})
}

// assertGitHubURLs checks the url.full of every client span: the endpoint, the contents path of the repository, no user
// info and no query (the ref is not recorded).
func assertGitHubURLs(t *testing.T, sink *spanSink, origin string) {
	t.Helper()

	seen := 0

	for _, span := range sink.sourceClientSpans() {
		for _, attr := range span.Attributes() {
			if string(attr.Key) != string(semconv.URLFullKey) {
				continue
			}

			full := attr.Value.AsString()
			seen++

			assert.True(t, strings.HasPrefix(full, origin+"/api/v3/repos/acme/flags/contents/"), full)
			assert.True(t, strings.HasSuffix(full, ".yaml"), full)
			assert.NotContains(t, full, "?")
			assert.NotContains(t, full, "@")
			assert.NotContains(t, full, githubToken())
		}
	}

	assert.Positive(t, seen, "the client spans carry the address")
}

// A redirect to another origin is refused: the token never leaves for the other server, which sees no request.
func TestE2E_FlagSourcesGitHubRedirectToAnotherOrigin(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		other, home := httpfake.New(httpfake.ETag), githubfake.New("/api/v3", "acme/flags", "main")
		other.Put("sets/one.yaml", []byte(setFileOne))
		home.Redirect("sets/one.yaml", "https://"+hostGitHub+portOther+"/sets/one.yaml")

		network := webNet(map[string]http.Handler{hostGitHub: home, hostGitHub + portOther: other})
		opts := secretOptions(map[string]string{githubTokenEnv: githubToken(), hookEnv: hookURL})
		deps, harness := newBubbleDeps(t, opts)
		deps.HTTPTransport = network

		doc := "version: 2\nconnections:\n  repo:\n" + githubConn(ghOrigin, "") +
			flagTail(httpSources("repo", "sets/one.yaml"))

		harness.start(t, parse(t, doc, opts), deps)
		harness.settle(t)

		harness.wantServes(t, "key-one", flagruntime.RouteUnknown, nil) // nothing is served from the other origin
		assert.Positive(t, home.Counts().Requests)
		assert.Empty(t, hostRequests(network, hostGitHub+portOther), "the other origin was never asked")
	})
}

// After an answer that says the request limit is used up, the relay does not call the repository before the reset time:
// the polls in between send no request, the flag sets keep their flags, the status shows the failed passes, and the
// first poll after the time reads the repository again and serves the change.
func TestE2E_FlagSourcesGitHubWaitsForTheReset(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		fake := githubfake.New("/api/v3", "acme/flags", "main")
		fake.RequireToken(githubToken())

		clk := &steppedClock{}
		clk.at.Store(clock.Now().UnixNano())

		fake.Put("flags/a.yaml", flagsYAML(1))
		fake.Put("flags/b.yaml", flagsYAML(2))
		fake.Put("flagsets/one.yaml", []byte(setFileOne))

		opts := secretOptions(map[string]string{githubTokenEnv: githubToken(), hookEnv: hookURL})
		deps, harness := newBubbleDeps(t, opts)
		deps.Now = clk.Now
		deps.HTTPTransport = webNet(map[string]http.Handler{hostGitHub: fake})

		doc := "version: 2\nconnections:\n  repo:\n" + githubConn(ghOrigin, "") +
			flagTail(httpSources("repo", "flagsets/one.yaml"))

		harness.start(t, parse(t, doc, opts), deps)
		harness.settle(t)
		harness.awaitGeneration(t, 1)

		fake.Put("flags/a.yaml", flagsYAML(10))
		fake.Throttle(clk.Now().Add(time.Hour))
		harness.poll(t)

		gated := fake.Counts().Requests
		failures := harness.core.Status().FlagSources.Source.Failures

		assert.Positive(t, failures, "the pass failed")
		assert.NotEmpty(t, harness.core.Status().FlagSources.Source.LastError, "the status shows the problem")
		assert.NotContains(t, harness.core.Status().FlagSources.Source.LastError, githubToken())

		// the repository is fine again, but the relay keeps to the reset time it was given
		fake.Throttle(time.Time{})

		for range 3 {
			harness.poll(t)
		}

		assert.Equal(t, gated, fake.Counts().Requests, "no request before the reset time")
		assert.Greater(t, harness.core.Status().FlagSources.Source.Failures, failures)

		harness.wantServes(t, "key-one", flagruntime.RouteFlagSet, 1) // the flags it had are still served

		clk.Advance(time.Hour)
		harness.poll(t)
		harness.awaitGeneration(t, 2)

		harness.wantServes(t, "key-one", flagruntime.RouteFlagSet, 10)
		assert.Empty(t, harness.core.Status().FlagSources.Source.LastError)
	})
}

// A token that cannot be read when the stores are built stops the start, names the connection, and leaves the token
// out of the error.
func TestFlagSourcesGitHub_BuildFailureNamesTheConnection(t *testing.T) {
	t.Parallel()

	opts := secretOptions(map[string]string{githubTokenEnv: githubToken(), hookEnv: hookURL})
	deps, _ := newDeps(t, opts)
	deps.Secrets = secretOptions(map[string]string{hookEnv: hookURL})

	doc := "version: 2\nconnections:\n  repo:\n" + githubConn("https://github.example.com", "") +
		flagTail(httpSources("repo", "flagsets/one.yaml"))

	_, err := relaycore.New(t.Context(), parse(t, doc, opts), deps)
	require.Error(t, err)

	buildErr, ok := errors.AsType[*relaycore.BuildError](err)
	require.True(t, ok)
	assert.Equal(t, "connections.repo", buildErr.Path)
	require.EqualError(
		t,
		err,
		"connections.repo: build repository store: githubToken: resolve secret: "+
			"secret cannot be resolved: environment variable GH_TOKEN is not set",
	)
}

func githubToken() string {
	return testsecret.Decode("UExBTlRFRC1HSVRIVUItVE9LRU4tNDcxMQ==")
}
