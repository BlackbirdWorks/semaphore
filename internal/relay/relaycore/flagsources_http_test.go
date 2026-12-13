package relaycore_test

import (
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	semconv "go.opentelemetry.io/otel/semconv/v1.26.0"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/flagdata"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
	"github.com/blackbirdworks/semaphore/internal/relay/relaycore"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/testhelpers/githubfake"
	"github.com/blackbirdworks/semaphore/testhelpers/httpfake"
)

const (
	httpTokenEnv = "WEB_TOKEN"
	setTwo       = "apiKeys: [key-two]\nflags:\n  - {key: flags/b.yaml}\n"
)

// httpConn is the body of an http connection named by the tests: the base URL and the token as a header.
func httpConn(url, more string) string {
	return "    type: http\n    url: " + url + "\n    headers:\n      Authorization: {fromEnv: " +
		httpTokenEnv + "}\n" + more
}

// httpSources are the key entries of flagSets.sources, on the connection.
func httpSources(conn string, keys ...string) string {
	var out strings.Builder

	for _, key := range keys {
		_, _ = out.WriteString("    - {connection: " + conn + ", key: " + key + "}\n")
	}

	return out.String()
}

// generation is the number of the generation the flag data holds.
func generation(harness *rig) uint64 { return harness.core.Status().FlagSources.Data.Generation }

// The flag sources on an http server, with each kind of validator: a flag set file that appears (a 404 before) and a
// changed flag file are live after one poll, and a flag set file that answers 404 again keeps its flags; a poll over
// files that did not change is answered 304 and reads no body when the server sends a validator, and compares the
// bytes when it sends none, so that no generation is built; every request is one client span and the token is in none.
func TestE2E_FlagSourcesHTTP(t *testing.T) {
	t.Parallel()

	type row struct {
		validators    httpfake.Validators
		wantNoBodies  bool
		wantNotModify bool
	}

	rows(t, map[string]row{
		"etag":          {validators: httpfake.ETag, wantNoBodies: true, wantNotModify: true},
		"last modified": {validators: httpfake.LastModified, wantNoBodies: true, wantNotModify: true},
		"no validator":  {validators: httpfake.None},
	}, func(t *testing.T, tt row) {
		t.Helper()

		fake := httpfake.New(tt.validators)
		fake.RequireHeader("Authorization", httpToken())
		fake.Put("flags/a.yaml", flagsYAML(1))
		fake.Put("flags/b.yaml", flagsYAML(2))
		fake.Put("flagsets/one.yaml", []byte(setFileOne))

		opts := secretOptions(map[string]string{httpTokenEnv: httpToken(), hookEnv: hookURL})
		sink := newSpanSink(t)
		deps, harness := newBubbleDeps(t, opts)
		sink.tune(deps)
		deps.HTTPTransport = webNet(map[string]http.Handler{"web.test": fake})

		doc := "version: 2\nconnections:\n  web:\n" + httpConn("https://web.test", "") +
			flagTail(httpSources("web", "flagsets/one.yaml", "flagsets/two.yaml"), "")

		harness.start(t, parse(t, doc, opts), deps)
		harness.settle(t)
		first := harness.awaitFirstPull(t)

		harness.wantServes(t, "key-one", flagruntime.RouteFlagSet, 1)
		harness.wantServes(t, "key-two", flagruntime.RouteUnknown, nil) // the second flag set file is not there yet

		// an unchanged poll builds no generation
		before, gen := fake.Counts(), generation(harness)

		harness.poll(t)

		after := fake.Counts()

		assert.Equal(t, gen, generation(harness), "nothing changed: no generation is built")
		assert.Equal(
			t,
			tt.wantNoBodies,
			after.Bodies == before.Bodies,
			"no file is downloaded when the server said not modified",
		)
		assert.Equal(t, tt.wantNotModify, after.NotModified > before.NotModified, "the server answered not modified")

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

		// a flag set file that the server stops serving keeps its flags, and the status shows the problem
		gen = generation(harness)

		fake.Delete("flagsets/one.yaml")
		harness.poll(t)

		harness.wantServes(t, "key-one", flagruntime.RouteFlagSet, 10)
		assert.Equal(t, gen, generation(harness), "no generation is built for a problem")
		assert.Equal(t, []flagdata.Problem{{
			File: "web/flagsets/one.yaml", Reason: problemKept, Kind: flagdata.ProblemUnreadable, KeptPrevious: true,
		}}, harness.invalid())

		// and it follows when the file is back
		fake.Put("flagsets/one.yaml", []byte(setFileOne))
		fake.Put("flags/a.yaml", flagsYAML(11))
		harness.poll(t)
		harness.awaitGeneration(t, gen+1)

		harness.wantServes(t, "key-one", flagruntime.RouteFlagSet, 11)
		harness.wantServes(t, "key-two", flagruntime.RouteFlagSet, 2)
		assert.Empty(t, harness.invalid())

		sink.assertClientSpanCount(t, fake.Counts().Requests, httpToken(), "PLANTED-HTTP-TOKEN")
		assertNoURLSecret(t, sink)
	})
}

// assertNoURLSecret checks the url.full of every client span: the address of the file, no user info and no query.
func assertNoURLSecret(t *testing.T, sink *spanSink) {
	t.Helper()

	seen := 0

	for _, span := range sink.Ended() {
		for _, attr := range span.Attributes() {
			if string(attr.Key) != string(semconv.URLFullKey) {
				continue
			}

			seen++

			assert.NotContains(t, attr.Value.AsString(), "@")
			assert.NotContains(t, attr.Value.AsString(), "?")
		}
	}

	assert.Positive(t, seen, "the client spans carry the address")
}

// A server that accepts a request and never answers it holds nothing but its own flag sets (the request of a hung
// server ends after 20 seconds by itself: the bubble never gets there, its clock does not move). The flag set on the
// server that answers is updated at once, pass after pass, and the one on the hung server keeps what it served until
// the server answers. The hung server gets one request, not one for each pass.
func TestE2E_FlagSourcesHTTPHungServerHoldsOnlyItsOwnFlagSets(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		fast, slow := httpfake.New(httpfake.ETag), httpfake.New(httpfake.ETag)
		fast.Put("flags/a.yaml", flagsYAML(1))
		fast.Put("sets/one.yaml", []byte(setFileOne))
		slow.Put("flags/b.yaml", flagsYAML(2))
		slow.Put("sets/two.yaml", []byte(setTwo))

		network := webNet(map[string]http.Handler{"fast.test": fast, "slow.test": slow})
		opts := secretOptions(map[string]string{httpTokenEnv: httpToken(), hookEnv: hookURL})
		deps, harness := newBubbleDeps(t, opts)
		deps.HTTPTransport = network

		doc := "version: 2\nconnections:\n  fast:\n" + httpConn("https://fast.test", "") + "  slow:\n" +
			httpConn("https://slow.test", "") +
			flagTail(httpSources("fast", "sets/one.yaml")+httpSources("slow", "sets/two.yaml"), "")

		harness.start(t, parse(t, doc, opts), deps)
		harness.settle(t)
		first := harness.awaitFirstPull(t)

		harness.wantServes(t, "key-two", flagruntime.RouteFlagSet, 2)

		release := slow.Hang()
		t.Cleanup(release)

		// the pass of the hung server starts, and its request is in flight: the next passes never ask again
		slow.Put("flags/b.yaml", flagsYAML(6))
		harness.poll(t)

		for gen, value := first+1, 5; value <= 7; gen, value = gen+1, value+1 {
			fast.Put("flags/a.yaml", flagsYAML(value))
			harness.poll(t)
			harness.awaitGeneration(t, gen)

			harness.wantServes(t, "key-one", flagruntime.RouteFlagSet, value) // the flag set follows at each pass
			harness.wantServes(t, "key-two", flagruntime.RouteFlagSet, 2)     // the hung one keeps what it served
		}

		// the status shows the one pass that does not end, and that the hung server was asked once
		var hung []flagsource.SourceStats

		for _, one := range harness.core.Status().FlagSources.Source.Sources {
			if strings.HasPrefix(one.Source, "slow/") {
				hung = append(hung, one)
			}
		}

		require.Len(t, hung, 1)
		assert.True(t, hung[0].Running)
		assert.False(t, hung[0].RunningSince.IsZero())
		assert.Equal(t, []string{
			"https://slow.test/sets/two.yaml", "https://slow.test/flags/b.yaml", "https://slow.test/sets/two.yaml",
		}, hostRequests(network, "slow.test"), "the first pull, and one request that waits: none piles up")

		// the request that waited is answered, and its pass ends with what the server holds now
		release()
		harness.awaitGeneration(t, first+4)
		harness.wantServes(t, "key-two", flagruntime.RouteFlagSet, 6)
	})
}

// A redirect to another origin is refused: the credentials never leave for the other server, which sees no request.
func TestE2E_FlagSourcesHTTPRedirectToAnotherOrigin(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		other, home := httpfake.New(httpfake.ETag), httpfake.New(httpfake.ETag)
		other.Put("flags/a.yaml", flagsYAML(1))
		other.Put("sets/one.yaml", []byte(setFileOne))
		home.Redirect("sets/one.yaml", "https://"+hostHome+portOther+"/sets/one.yaml")

		network := webNet(map[string]http.Handler{hostHome: home, hostHome + portOther: other})
		opts := secretOptions(map[string]string{httpTokenEnv: httpToken(), hookEnv: hookURL})
		deps, harness := newBubbleDeps(t, opts)
		deps.HTTPTransport = network

		doc := "version: 2\nconnections:\n  web:\n" + httpConn("https://"+hostHome, "") +
			flagTail(httpSources("web", "sets/one.yaml"), "")

		harness.start(t, parse(t, doc, opts), deps)
		harness.settle(t)

		harness.wantServes(t, "key-one", flagruntime.RouteUnknown, nil) // nothing is served from the other origin
		assert.Equal(t, []string{"https://home.test/sets/one.yaml"}, hostRequests(network, hostHome))
		assert.Empty(t, hostRequests(network, hostHome+portOther), "the other origin was never asked")
	})
}

// An https server with its own certificate authority: the connection trusts it with tls.caBundleFile, and without it
// the flag set is not served.
func TestE2E_FlagSourcesHTTPTLS(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		wantFailures uint64
		wantRoute    flagruntime.Route
		withCA       bool
	}{
		{name: "the bundle holds the authority", withCA: true, wantRoute: flagruntime.RouteFlagSet},
		{name: "no bundle: the certificate is unknown", wantRoute: flagruntime.RouteUnknown, wantFailures: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fake := httpfake.New(httpfake.ETag)
			srv := httptest.NewTLSServer(fake)
			t.Cleanup(srv.Close)

			fake.Put("flags/a.yaml", flagsYAML(1))
			fake.Put("sets/one.yaml", []byte(setFileOne))

			bundle := filepath.Join(t.TempDir(), "ca.pem")
			require.NoError(t, os.WriteFile(bundle, pem.EncodeToMemory(
				&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}), 0o600))

			more := ""
			if tt.withCA {
				more = "    tls: {caBundleFile: " + bundle + "}\n"
			}

			hook, hooks := hookServer(t)
			opts := secretOptions(map[string]string{httpTokenEnv: httpToken(), hookEnv: hook})
			opts.ReadFile = os.ReadFile
			deps, harness := newDeps(t, opts)

			doc := "version: 2\nconnections:\n  web:\n" + httpConn(srv.URL, more) +
				flagTail(httpSources("web", "sets/one.yaml"), "")

			harness.start(t, parse(t, doc, opts), deps)
			harness.settle(t)

			if tt.withCA {
				harness.awaitGeneration(t, 1)

				select {
				case <-hooks:
				case <-time.After(waitBound):
					require.FailNow(t, "the change of the flag set did not reach the notifier")
				}
			}

			_, route := harness.value("key-one")
			assert.Equal(t, tt.wantRoute, route)
			assert.Equal(t, tt.wantFailures, harness.core.Status().FlagSources.Source.Failures)
		})
	}
}

// The request limit of an http or github connection counts the reads of the flag set file and the flag files together:
// a flag set whose request is refused keeps what it served, is listed with the reason, and recovers on a later poll;
// the refusals are counted for the connection.
func TestE2E_FlagSourcesRequestLimit(t *testing.T) {
	t.Parallel()

	type row struct {
		handler http.Handler
		put     func(key string, data []byte)
		env     string
		token   string
		conn    string
		name    string
	}

	web, repo := httpfake.New(httpfake.ETag), githubfake.New("/api/v3", "acme/flags", "main")
	limit := "    maxRequestsPerSecond: 2\n"

	rows(t, map[string]row{
		typeHTTP: {
			handler: web, put: web.Put, env: httpTokenEnv, token: httpToken(), name: "web",
			conn: httpConn("https://web.test", limit),
		},
		"github": {
			handler: repo, put: repo.Put, env: githubTokenEnv, token: githubToken(), name: "repo",
			conn: githubConn("https://web.test", limit),
		},
	}, func(t *testing.T, tt row) {
		t.Helper()

		clk := &steppedClock{}
		clk.at.Store(clock.Now().UnixNano())

		tt.put("flags/a.yaml", flagsYAML(1))
		tt.put("sets/one.yaml", []byte(setFileOne))

		opts := secretOptions(map[string]string{tt.env: tt.token, hookEnv: hookURL})
		deps, harness := newBubbleDeps(t, opts)
		deps.Now = clk.Now
		deps.HTTPTransport = webNet(map[string]http.Handler{"web.test": tt.handler})

		doc := "version: 2\nconnections:\n  " + tt.name + ":\n" + tt.conn +
			flagTail(httpSources(tt.name, "sets/one.yaml"), "")

		harness.start(t, parse(t, doc, opts), deps)
		harness.settle(t)
		harness.awaitGeneration(t, 1)

		tt.put("flags/a.yaml", flagsYAML(7))

		for range 3 {
			harness.poll(t)
		}

		limits := harness.core.Status().RequestLimits
		require.Len(t, limits, 1)
		assert.Equal(
			t,
			relaycore.RequestLimitStatus{Connection: tt.name, MaxPerSecond: 2, Refused: limits[0].Refused},
			limits[0],
		)
		assert.Positive(t, limits[0].Refused)

		harness.wantServes(
			t,
			"key-one",
			flagruntime.RouteFlagSet,
			1,
		) // what was served stays while the requests are refused

		// a second later the bucket is full again
		clk.Advance(2 * time.Second)
		harness.poll(t)
		harness.awaitGeneration(t, 2)
		harness.wantServes(t, "key-one", flagruntime.RouteFlagSet, 7)
	})
}

// Parse refuses what no relay could run, with the path of the setting: a prefix on an http source is one of them.
func TestFlagSourcesHTTP_PrefixIsRefused(t *testing.T) {
	t.Parallel()

	doc := "version: 2\nconnections:\n  web:\n" + httpConn("https://flags.example.com", "") +
		flagTail("    - {connection: web, prefix: sets/}\n", "")

	_, err := bootstrap.Parse(
		[]byte(doc),
		nil,
		secretOptions(map[string]string{httpTokenEnv: "x", hookEnv: "http://h"}),
	)
	require.ErrorIs(t, err, bootstrap.ErrNotAllowed)
	require.EqualError(
		t,
		err,
		`flagSets.sources[0].prefix (line 11): key not allowed here: connection "web" is of type http, `+
			`github, gitlab, bitbucket, kubernetesConfigMap, mongodb, postgresql or dynamodb: it cannot be listed, so name the `+
			"file with key\nflagSets.sources[0].key (line 11): required value missing: "+
			`name the flag set file of connection "web"`,
	)
}

func httpToken() string {
	return "Bearer " + testsecret.Decode("UExBTlRFRC1IVFRQLVRPS0VOLTQ3MTE=")
}
