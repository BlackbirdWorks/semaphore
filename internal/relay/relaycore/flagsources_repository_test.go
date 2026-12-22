package relaycore_test

import (
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	semconv "go.opentelemetry.io/otel/semconv/v1.40.0"

	"github.com/blackbirdworks/semaphore/internal/relay/flagdata"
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

func repositoryKinds() map[string]repositoryKind {
	return map[string]repositoryKind{
		typeBitbucket: {
			name:     typeBitbucket,
			tokenEnv: "BB_TOKEN",
			token:    testsecret.Decode("UExBTlRFRC1CSVRCVUNLRVQtVE9LRU4tNDcxMQ=="),
			newFake: func(branch string) repositoryFake {
				return bitbucketfake.New("/bb", "acme/flags", branch, httpfake.ETag)
			},
			conn: func(address string) string {
				return "    type: bitbucket\n    repositorySlug: acme/flags\n    endpoint: " + address + "/bb\n" +
					"    bitbucketToken: {fromEnv: BB_TOKEN}\n"
			},
			tokenSetting: "bitbucketToken",
			selfURL:      "https://bitbucket.example.com",
			urlPrefix:    "/bb/2.0/repositories/acme/flags/src/main/",
			urlSuffix:    ".yaml",
		},
		typeGitLab: {
			name:     typeGitLab,
			tokenEnv: "GL_TOKEN",
			token:    testsecret.Decode("UExBTlRFRC1HSVRMQUItVE9LRU4tNDcxMQ=="),
			newFake: func(branch string) repositoryFake {
				return gitlabfake.New("/gitlab", "acme/team/flags", branch, httpfake.ETag)
			},
			conn: func(address string) string {
				return "    type: gitlab\n    repositorySlug: acme/team/flags\n    endpoint: " + address + "/gitlab\n" +
					"    gitlabToken: {fromEnv: GL_TOKEN}\n"
			},
			tokenSetting: "gitlabToken",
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

	rows(t, repositoryKinds(), func(t *testing.T, kind repositoryKind) {
		t.Helper()

		fake := kind.newFake("main")
		fake.RequireToken(kind.token)
		fake.Put("flags/a.yaml", flagsYAML(1))
		fake.Put("flags/b.yaml", flagsYAML(2))
		fake.Put("flagsets/one.yaml", []byte(setFileOne))

		opts := secretOptions(map[string]string{kind.tokenEnv: kind.token, hookEnv: hookURL})
		sink := newSpanSink(t)
		deps, harness := newBubbleDeps(t, opts)
		sink.tune(deps)
		deps.HTTPTransport = webNet(map[string]http.Handler{hostRepo: fake})

		doc := "version: 2\nconnections:\n  repo:\n" + kind.conn("https://repo.test") +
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

		sink.assertClientSpanCount(t, fake.Counts().Requests, kind.token)
		assertRepositoryURLs(t, sink, "https://repo.test", &kind)
	})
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

	rows(t, repositoryKinds(), func(t *testing.T, kind repositoryKind) {
		t.Helper()

		other, home := httpfake.New(httpfake.ETag), kind.newFake("main")
		other.Put("sets/one.yaml", []byte(setFileOne))
		home.Redirect("sets/one.yaml", "https://"+hostRepo+portOther+"/sets/one.yaml")

		network := webNet(map[string]http.Handler{hostRepo: home, hostRepo + portOther: other})
		opts := secretOptions(map[string]string{kind.tokenEnv: kind.token, hookEnv: hookURL})
		deps, harness := newBubbleDeps(t, opts)
		deps.HTTPTransport = network

		doc := "version: 2\nconnections:\n  repo:\n" + kind.conn("https://repo.test") +
			flagTail(httpSources("repo", "sets/one.yaml"))

		harness.start(t, parse(t, doc, opts), deps)
		harness.settle(t)

		harness.wantServes(t, "key-one", flagruntime.RouteUnknown, nil) // nothing is served from the other origin
		assert.Positive(t, home.Counts().Requests)
		assert.Empty(t, hostRequests(network, hostRepo+portOther), "the other origin was never asked")
	})
}

// After an answer that says the request limit is used up, the relay does not call the repository before the reset time:
// the polls in between send no request, the flag sets keep their flags, the status shows the failed passes, and the
// first poll after the time reads the repository again and serves the change.
func TestE2E_FlagSourcesRepositoryWaitsForTheReset(t *testing.T) {
	t.Parallel()

	rows(t, repositoryKinds(), func(t *testing.T, kind repositoryKind) {
		t.Helper()

		fake := kind.newFake("main")
		fake.RequireToken(kind.token)

		clk := &steppedClock{}
		clk.at.Store(clock.Now().UnixNano())

		fake.Put("flags/a.yaml", flagsYAML(1))
		fake.Put("flags/b.yaml", flagsYAML(2))
		fake.Put("flagsets/one.yaml", []byte(setFileOne))

		opts := secretOptions(map[string]string{kind.tokenEnv: kind.token, hookEnv: hookURL})
		deps, harness := newBubbleDeps(t, opts)
		deps.Now = clk.Now
		deps.HTTPTransport = webNet(map[string]http.Handler{hostRepo: fake})

		doc := "version: 2\nconnections:\n  repo:\n" + kind.conn("https://repo.test") +
			flagTail(httpSources("repo", "flagsets/one.yaml"))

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
func TestFlagSourcesRepository_BuildFailureNamesTheConnection(t *testing.T) {
	t.Parallel()

	for _, kind := range repositoryKinds() {
		t.Run(kind.name, func(t *testing.T) {
			t.Parallel()

			opts := secretOptions(map[string]string{kind.tokenEnv: kind.token, hookEnv: hookURL})
			deps, _ := newDeps(t, opts)
			deps.Secrets = secretOptions(map[string]string{hookEnv: hookURL})

			doc := "version: 2\nconnections:\n  repo:\n" + kind.conn(kind.selfURL) +
				flagTail(httpSources("repo", "flagsets/one.yaml"))

			_, err := relaycore.New(t.Context(), parse(t, doc, opts), deps)
			require.Error(t, err)

			buildErr, ok := errors.AsType[*relaycore.BuildError](err)
			require.True(t, ok)
			assert.Equal(t, "connections.repo", buildErr.Path)
			require.EqualError(
				t,
				err,
				"connections.repo: build repository store: "+kind.tokenSetting+": resolve secret: "+
					"secret cannot be resolved: environment variable "+
					kind.tokenEnv+" is not set",
			)
		})
	}
}
