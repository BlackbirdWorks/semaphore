package relaycore_test

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	semconv "go.opentelemetry.io/otel/semconv/v1.26.0"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/relaycore"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/testhelpers/bitbucketfake"
	"github.com/blackbirdworks/semaphore/testhelpers/gitlabfake"
	"github.com/blackbirdworks/semaphore/testhelpers/httpfake"
)

// repositoryFake is what the fake servers of the two hosted repositories (Bitbucket and GitLab) have in common: an
// HTTP handler with files, a token gate and a throttle.
type repositoryFake interface {
	http.Handler
	RequireToken(token string)
	Throttle(reset time.Time, retryAfterSeconds int)
	Put(key string, data []byte)
	Delete(key string)
	Redirect(key, address string)
	Counts() httpfake.Counts
}

// repositoryKind is one hosted repository kind: its connection body, its fake, and the shape of the file URLs that its
// client calls.
type repositoryKind struct {
	newFake func(branch string) repositoryFake
	// conn is the body of a connection of this kind named by the tests, on an address with a path prefix.
	conn func(address string) string
	name string
	// tokenEnv and token are the variable that holds the token and the planted token.
	tokenEnv string
	token    string
	// tokenSetting is the name of the token setting, which an error about a token that cannot be read names.
	tokenSetting string
	// selfURL is an address that is never called.
	selfURL string
	// urlPrefix and urlSuffix bound the url.full of every client span, after the endpoint.
	urlPrefix string
	urlSuffix string
}

func repositoryKinds() []repositoryKind {
	return []repositoryKind{
		{
			name:     "bitbucket",
			tokenEnv: testsecret.Decode("QkJfVE9LRU4="),
			token:    testsecret.Decode("UExBTlRFRC1CSVRCVUNLRVQtVE9LRU4tNDcxMQ=="),
			newFake: func(branch string) repositoryFake {
				return bitbucketfake.New("/bb", "acme/flags", branch, httpfake.ETag)
			},
			conn: func(address string) string {
				return "    type: bitbucket\n    repositorySlug: acme/flags\n    endpoint: " + address + "/bb\n" +
					"    bitbucketToken: {fromEnv: BB_TOKEN}\n"
			},
			tokenSetting: testsecret.Decode("Yml0YnVja2V0VG9rZW4="),
			selfURL:      "https://bitbucket.example.com",
			urlPrefix:    "/bb/2.0/repositories/acme/flags/src/main/",
			urlSuffix:    ".yaml",
		},
		{
			name:     "gitlab",
			tokenEnv: testsecret.Decode("R0xfVE9LRU4="),
			token:    testsecret.Decode("UExBTlRFRC1HSVRMQUItVE9LRU4tNDcxMQ=="),
			newFake: func(branch string) repositoryFake {
				return gitlabfake.New("/gitlab", "acme/team/flags", branch, httpfake.ETag)
			},
			conn: func(address string) string {
				return "    type: gitlab\n    repositorySlug: acme/team/flags\n    endpoint: " + address + "/gitlab\n" +
					"    gitlabToken: {fromEnv: GL_TOKEN}\n"
			},
			tokenSetting: testsecret.Decode("Z2l0bGFiVG9rZW4="),
			selfURL:      "https://gitlab.example.com",
			urlPrefix:    "/gitlab/api/v4/projects/acme%2Fteam%2Fflags/repository/files/",
			urlSuffix:    "%2Eyaml/raw",
		},
	}
}

// The flag sources on a Bitbucket or a GitLab repository: a flag set file that appears and a changed flag file are
// live after one poll; a poll over files that did not change is answered 304 for every file and downloads nothing; a
// flag set file that is away keeps its flags and follows when it is back; every request is one client span below a
// pass, the requests went to the configured endpoint only, and the token is in no span.
func TestE2E_FlagSourcesRepository(t *testing.T) {
	t.Parallel()

	for _, kind := range repositoryKinds() {
		t.Run(kind.name, func(t *testing.T) {
			t.Parallel()

			fake := kind.newFake("main")
			fake.RequireToken(kind.token)

			srv := httptest.NewServer(fake)
			t.Cleanup(srv.Close)

			fake.Put("flags/a.yaml", flagsYAML(1))
			fake.Put("flags/b.yaml", flagsYAML(2))
			fake.Put("flagsets/one.yaml", []byte(setFileOne))

			hookURL, _ := hookServer(t)
			opts := secretOptions(map[string]string{kind.tokenEnv: kind.token, hookEnv: hookURL})
			sink := newSpanSink(t)
			deps, harness := newDeps(t, opts)
			sink.tune(deps)

			doc := "version: 2\nconnections:\n  repo:\n" + kind.conn(srv.URL) +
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

			sink.assertClientSpanCount(t, fake.Counts().Requests, kind.token)
			assertRepositoryURLs(t, sink, srv.URL, &kind)
		})
	}
}

// assertRepositoryURLs checks the url.full of every client span: the endpoint and the file path of the kind (Bitbucket:
// the source path with the branch as one segment; GitLab: the files path of the project, the slug and the file each one
// segment), no user info and no query.
func assertRepositoryURLs(t *testing.T, sink *spanSink, origin string, kind *repositoryKind) {
	t.Helper()

	seen := 0

	for _, span := range sink.sourceClientSpans() {
		for _, attr := range span.Attributes() {
			if string(attr.Key) != string(semconv.URLFullKey) {
				continue
			}

			full := attr.Value.AsString()
			seen++

			assert.True(t, strings.HasPrefix(full, origin+kind.urlPrefix), full)
			assert.True(t, strings.HasSuffix(full, kind.urlSuffix), full)
			assert.NotContains(t, full, "?")
			assert.NotContains(t, full, "@")
			assert.NotContains(t, full, kind.token)
		}
	}

	assert.Positive(t, seen, "the client spans carry the address")
}

// A redirect to another origin is refused: the token never leaves for the other server, which sees no request.
func TestE2E_FlagSourcesRepositoryRedirectToAnotherOrigin(t *testing.T) {
	t.Parallel()

	for _, kind := range repositoryKinds() {
		t.Run(kind.name, func(t *testing.T) {
			t.Parallel()

			other := httpfake.New(httpfake.ETag)
			otherSrv := httptest.NewServer(other)
			t.Cleanup(otherSrv.Close)

			other.Put("sets/one.yaml", []byte(setFileOne))

			home := kind.newFake("main")
			homeSrv := httptest.NewServer(home)
			t.Cleanup(homeSrv.Close)

			home.Redirect("sets/one.yaml", otherSrv.URL+"/sets/one.yaml")

			hookURL, _ := hookServer(t)
			opts := secretOptions(map[string]string{kind.tokenEnv: kind.token, hookEnv: hookURL})
			deps, harness := newDeps(t, opts)

			doc := "version: 2\nconnections:\n  repo:\n" + kind.conn(homeSrv.URL) +
				flagTail(httpSources("repo", "sets/one.yaml"), "")

			harness.start(t, parse(t, doc, opts), deps)
			harness.settle(t)

			_, route := harness.value("key-one")
			assert.Equal(t, flagruntime.RouteUnknown, route, "nothing is served from the other origin")
			assert.Positive(t, home.Counts().Requests)
			assert.Zero(t, other.Counts().Requests, "the other origin was never asked")
		})
	}
}

// After an answer that says the request limit is used up, the relay does not call the repository before the reset time:
// the polls in between send no request, the flag sets keep their flags, the status shows the failed passes, and the
// first poll after the time reads the repository again and serves the change.
func TestE2E_FlagSourcesRepositoryWaitsForTheReset(t *testing.T) {
	t.Parallel()

	for _, kind := range repositoryKinds() {
		t.Run(kind.name, func(t *testing.T) {
			t.Parallel()

			fake := kind.newFake("main")
			fake.RequireToken(kind.token)

			srv := httptest.NewServer(fake)
			t.Cleanup(srv.Close)

			clk := &steppedClock{}
			clk.at.Store(clock.Now().UnixNano())

			fake.Put("flags/a.yaml", flagsYAML(1))
			fake.Put("flags/b.yaml", flagsYAML(2))
			fake.Put("flagsets/one.yaml", []byte(setFileOne))

			hookURL, _ := hookServer(t)
			opts := secretOptions(map[string]string{kind.tokenEnv: kind.token, hookEnv: hookURL})
			deps, harness := newDeps(t, opts)
			deps.Now = clk.Now

			doc := "version: 2\nconnections:\n  repo:\n" + kind.conn(srv.URL) +
				flagTail(httpSources("repo", "flagsets/one.yaml"), "")

			harness.start(t, parse(t, doc, opts), deps)
			harness.settle(t)
			harness.awaitGeneration(t, 1)

			fake.Put("flags/a.yaml", flagsYAML(10))
			fake.Throttle(clk.Now().Add(time.Hour), 0)
			harness.poll(t)

			gated := fake.Counts().Requests
			failures := harness.core.Status().FlagSources.Source.Failures

			assert.Positive(t, failures, "the pass failed")
			assert.NotEmpty(t, harness.core.Status().FlagSources.Source.LastError, "the status shows the problem")
			assert.NotContains(t, harness.core.Status().FlagSources.Source.LastError, kind.token)

			// the repository is fine again, but the relay keeps to the reset time it was given
			fake.Throttle(time.Time{}, 0)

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
		})
	}
}

// A token that cannot be read when the stores are built stops the start, names the connection, and leaves the token
// out of the error.
func TestFlagSourcesRepository_BuildFailureNamesTheConnection(t *testing.T) {
	t.Parallel()

	for _, kind := range repositoryKinds() {
		t.Run(kind.name, func(t *testing.T) {
			t.Parallel()

			hookURL, _ := hookServer(t)
			opts := secretOptions(map[string]string{kind.tokenEnv: kind.token, hookEnv: hookURL})
			deps, _ := newDeps(t, opts)
			deps.Secrets = secretOptions(map[string]string{hookEnv: hookURL})

			doc := "version: 2\nconnections:\n  repo:\n" + kind.conn(kind.selfURL) +
				flagTail(httpSources("repo", "flagsets/one.yaml"), "")

			_, err := relaycore.New(t.Context(), parse(t, doc, opts), deps)
			require.Error(t, err)

			buildErr, ok := errors.AsType[*relaycore.BuildError](err)
			require.True(t, ok)
			assert.Equal(t, "connections.repo", buildErr.Path)
			assert.Contains(t, err.Error(), kind.tokenSetting)
			assert.NotContains(t, err.Error(), kind.token)
		})
	}
}
