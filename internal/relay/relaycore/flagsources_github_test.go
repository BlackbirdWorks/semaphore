package relaycore_test

import (
	"errors"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	semconv "go.opentelemetry.io/otel/semconv/v1.26.0"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/relaycore"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/testhelpers/githubfake"
	"github.com/blackbirdworks/semaphore/testhelpers/httpfake"
)

const (
	githubTokenEnv = "GH_TOKEN"
	githubToken    = "PLANTED-GITHUB-TOKEN-4711"
)

// githubConn is the body of a github connection named by the tests, on a GitHub Enterprise Server address.
func githubConn(url, more string) string {
	return "    type: github\n    repositorySlug: acme/flags\n    endpoint: " + url + "/api/v3\n" +
		"    githubToken: {fromEnv: " + githubTokenEnv + "}\n" + more
}

// The flag sources on a GitHub repository: a flag set file that appears and a changed flag file are live after one
// poll; a poll over files that did not change is answered 304 for every file and downloads nothing; a flag set file
// that is away keeps its flags and follows when it is back; every request is one client span below a pass, the
// requests went to the configured endpoint only, and the token is in no span.
func TestE2E_FlagSourcesGitHub(t *testing.T) {
	t.Parallel()

	fake := githubfake.New("/api/v3", "acme/flags", "main")
	fake.RequireToken(githubToken)

	srv := httptest.NewServer(fake)
	t.Cleanup(srv.Close)

	fake.Put("flags/a.yaml", flagsYAML(1))
	fake.Put("flags/b.yaml", flagsYAML(2))
	fake.Put("flagsets/one.yaml", []byte(setFileOne))

	hookURL, _ := hookServer(t)
	opts := secretOptions(map[string]string{githubTokenEnv: githubToken, hookEnv: hookURL})
	sink := newSpanSink(t)
	deps, harness := newDeps(t, opts)
	sink.tune(deps)

	doc := "version: 2\nconnections:\n  repo:\n" + githubConn(srv.URL, "") +
		flagTail(httpSources("repo", "flagsets/one.yaml", "flagsets/two.yaml"), "")

	harness.start(t, parse(t, doc, opts), deps)
	harness.settle(t)
	first := harness.awaitFirstPull(t)

	got, route := harness.value("key-one")
	assert.Equal(t, flagruntime.RouteFlagSet, route)
	assert.EqualValues(t, 1, got)

	_, route = harness.value("key-two")
	assert.Equal(t, flagruntime.RouteUnknown, route, "the second flag set file is not there yet")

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

	got, _ = harness.value("key-one")
	assert.EqualValues(t, 10, got)

	// a flag set file that was a 404 appears
	fake.Put("flagsets/two.yaml", []byte(setTwo))
	harness.poll(t)
	harness.awaitGeneration(t, first+2)

	got, route = harness.value("key-two")
	assert.Equal(t, flagruntime.RouteFlagSet, route)
	assert.EqualValues(t, 2, got)

	// a flag set file that is away keeps its flags, and the status shows the problem
	gen = generation(harness)

	fake.Delete("flagsets/one.yaml")
	harness.poll(t)

	got, route = harness.value("key-one")
	assert.Equal(t, flagruntime.RouteFlagSet, route)
	assert.EqualValues(t, 10, got)
	assert.Equal(t, gen, generation(harness), "no generation is built for a problem")

	invalid := harness.core.Status().FlagSources.Data.Invalid
	require.Len(t, invalid, 1)
	assert.Equal(t, "repo/flagsets/one.yaml", invalid[0].File)
	assert.True(t, invalid[0].KeptPrevious)

	fake.Put("flagsets/one.yaml", []byte(setFileOne))
	harness.poll(t)
	assert.Empty(t, harness.core.Status().FlagSources.Data.Invalid)

	sink.assertClientSpanCount(t, fake.Counts().Requests, githubToken)
	assertGitHubURLs(t, sink, srv.URL)
}

// assertGitHubURLs checks the url.full of every client span: the endpoint, the contents path of the repository, no user
// info and no query (the ref is not recorded).
func assertGitHubURLs(t *testing.T, sink *spanSink, origin string) {
	t.Helper()

	seen := 0

	for _, span := range sink.Ended() {
		for _, attr := range span.Attributes() {
			if string(attr.Key) != string(semconv.URLFullKey) {
				continue
			}

			full := attr.Value.AsString()
			if parsed, err := url.Parse(full); err == nil && parsed.Path == "" {
				// the client span of a webhook kind of the harness: scheme and host only, its path is a secret
				continue
			}

			seen++

			assert.True(t, strings.HasPrefix(full, origin+"/api/v3/repos/acme/flags/contents/"), full)
			assert.True(t, strings.HasSuffix(full, ".yaml"), full)
			assert.NotContains(t, full, "?")
			assert.NotContains(t, full, "@")
			assert.NotContains(t, full, githubToken)
		}
	}

	assert.Positive(t, seen, "the client spans carry the address")
}

// A redirect to another origin is refused: the token never leaves for the other server, which sees no request.
func TestE2E_FlagSourcesGitHubRedirectToAnotherOrigin(t *testing.T) {
	t.Parallel()

	other := httpfake.New(httpfake.ETag)
	otherSrv := httptest.NewServer(other)
	t.Cleanup(otherSrv.Close)

	other.Put("sets/one.yaml", []byte(setFileOne))

	home := githubfake.New("/api/v3", "acme/flags", "main")
	homeSrv := httptest.NewServer(home)
	t.Cleanup(homeSrv.Close)

	home.Redirect("sets/one.yaml", otherSrv.URL+"/sets/one.yaml")

	hookURL, _ := hookServer(t)
	opts := secretOptions(map[string]string{githubTokenEnv: githubToken, hookEnv: hookURL})
	deps, harness := newDeps(t, opts)

	doc := "version: 2\nconnections:\n  repo:\n" + githubConn(homeSrv.URL, "") +
		flagTail(httpSources("repo", "sets/one.yaml"), "")

	harness.start(t, parse(t, doc, opts), deps)
	harness.settle(t)

	_, route := harness.value("key-one")
	assert.Equal(t, flagruntime.RouteUnknown, route, "nothing is served from the other origin")
	assert.Positive(t, home.Counts().Requests)
	assert.Zero(t, other.Counts().Requests, "the other origin was never asked")
}

// The request limit of a github connection counts the reads of the flag set file and the flag files together.
func TestE2E_FlagSourcesGitHubRequestLimit(t *testing.T) {
	t.Parallel()

	fake := githubfake.New("/api/v3", "acme/flags", "main")
	srv := httptest.NewServer(fake)
	t.Cleanup(srv.Close)

	clk := &steppedClock{}
	clk.at.Store(clock.Now().UnixNano())

	fake.Put("flags/a.yaml", flagsYAML(1))
	fake.Put("sets/one.yaml", []byte(setFileOne))

	hookURL, _ := hookServer(t)
	opts := secretOptions(map[string]string{githubTokenEnv: githubToken, hookEnv: hookURL})
	deps, harness := newDeps(t, opts)
	deps.Now = clk.Now

	limited := githubConn(srv.URL, "    maxRequestsPerSecond: "+strconv.Itoa(2)+"\n")
	doc := "version: 2\nconnections:\n  repo:\n" + limited +
		flagTail(httpSources("repo", "sets/one.yaml"), "")

	harness.start(t, parse(t, doc, opts), deps)
	harness.settle(t)
	harness.awaitGeneration(t, 1)

	fake.Put("flags/a.yaml", flagsYAML(7))

	for range 3 {
		harness.poll(t)
	}

	status := harness.core.Status()

	require.Len(t, status.RequestLimits, 1)
	assert.Equal(t, relaycore.RequestLimitStatus{
		Connection: "repo", MaxPerSecond: 2, Refused: status.RequestLimits[0].Refused,
	}, status.RequestLimits[0])
	assert.Positive(t, status.RequestLimits[0].Refused)

	clk.Advance(2 * time.Second)
	harness.poll(t)
	harness.awaitGeneration(t, 2)

	got, _ := harness.value("key-one")
	assert.EqualValues(t, 7, got)
}

// After an answer that says the request limit is used up, the relay does not call the repository before the reset time:
// the polls in between send no request, the flag sets keep their flags, the status shows the failed passes, and the
// first poll after the time reads the repository again and serves the change.
func TestE2E_FlagSourcesGitHubWaitsForTheReset(t *testing.T) {
	t.Parallel()

	fake := githubfake.New("/api/v3", "acme/flags", "main")
	fake.RequireToken(githubToken)

	srv := httptest.NewServer(fake)
	t.Cleanup(srv.Close)

	clk := &steppedClock{}
	clk.at.Store(clock.Now().UnixNano())

	fake.Put("flags/a.yaml", flagsYAML(1))
	fake.Put("flags/b.yaml", flagsYAML(2))
	fake.Put("flagsets/one.yaml", []byte(setFileOne))

	hookURL, _ := hookServer(t)
	opts := secretOptions(map[string]string{githubTokenEnv: githubToken, hookEnv: hookURL})
	deps, harness := newDeps(t, opts)
	deps.Now = clk.Now

	doc := "version: 2\nconnections:\n  repo:\n" + githubConn(srv.URL, "") +
		flagTail(httpSources("repo", "flagsets/one.yaml"), "")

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
	assert.NotContains(t, harness.core.Status().FlagSources.Source.LastError, githubToken)

	// the repository is fine again, but the relay keeps to the reset time it was given
	fake.Throttle(time.Time{})

	for range 3 {
		harness.poll(t)
	}

	assert.Equal(t, gated, fake.Counts().Requests, "no request before the reset time")
	assert.Greater(t, harness.core.Status().FlagSources.Source.Failures, failures)

	got, route := harness.value("key-one")
	assert.Equal(t, flagruntime.RouteFlagSet, route)
	assert.EqualValues(t, 1, got, "the flags it had are still served")

	clk.Advance(time.Hour)
	harness.poll(t)
	harness.awaitGeneration(t, 2)

	got, _ = harness.value("key-one")
	assert.EqualValues(t, 10, got)
	assert.Empty(t, harness.core.Status().FlagSources.Source.LastError)
}

// A token that cannot be read when the stores are built stops the start, names the connection, and leaves the token
// out of the error.
func TestFlagSourcesGitHub_BuildFailureNamesTheConnection(t *testing.T) {
	t.Parallel()

	hookURL, _ := hookServer(t)
	opts := secretOptions(map[string]string{githubTokenEnv: githubToken, hookEnv: hookURL})
	deps, _ := newDeps(t, opts)
	deps.Secrets = secretOptions(map[string]string{hookEnv: hookURL})

	doc := "version: 2\nconnections:\n  repo:\n" + githubConn("https://github.example.com", "") +
		flagTail(httpSources("repo", "flagsets/one.yaml"), "")

	_, err := relaycore.New(t.Context(), parse(t, doc, opts), deps)
	require.Error(t, err)

	buildErr, ok := errors.AsType[*relaycore.BuildError](err)
	require.True(t, ok)
	assert.Equal(t, "connections.repo", buildErr.Path)
	assert.Contains(t, err.Error(), "githubToken")
	assert.NotContains(t, err.Error(), githubToken)
}
