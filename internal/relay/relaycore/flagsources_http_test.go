package relaycore_test

import (
	"encoding/pem"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/blackbirdworks/semaphore/internal/testsecret"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	semconv "go.opentelemetry.io/otel/semconv/v1.26.0"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
	"github.com/blackbirdworks/semaphore/internal/relay/relaycore"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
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

	tests := []struct {
		name          string
		validators    httpfake.Validators
		wantNoBodies  bool
		wantNotModify bool
	}{
		{name: "etag", validators: httpfake.ETag, wantNoBodies: true, wantNotModify: true},
		{name: "last modified", validators: httpfake.LastModified, wantNoBodies: true, wantNotModify: true},
		{name: "no validator", validators: httpfake.None},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fake := httpfake.New(tt.validators)
			fake.RequireHeader("Authorization", httpToken())

			srv := httptest.NewServer(fake)
			t.Cleanup(srv.Close)

			fake.Put("flags/a.yaml", flagsYAML(1))
			fake.Put("flags/b.yaml", flagsYAML(2))
			fake.Put("flagsets/one.yaml", []byte(setFileOne))

			hookURL, _ := hookServer(t)
			opts := secretOptions(map[string]string{httpTokenEnv: httpToken(), hookEnv: hookURL})
			sink := newSpanSink(t)
			deps, harness := newDeps(t, opts)
			sink.tune(deps)

			doc := "version: 2\nconnections:\n  web:\n" + httpConn(srv.URL, "") +
				flagTail(httpSources("web", "flagsets/one.yaml", "flagsets/two.yaml"), "")

			harness.start(t, parse(t, doc, opts), deps)
			harness.settle(t)
			first := harness.awaitFirstPull(t)

			got, route := harness.value("key-one")
			assert.Equal(t, flagruntime.RouteFlagSet, route)
			assert.EqualValues(t, 1, got)

			_, route = harness.value("key-two")
			assert.Equal(t, flagruntime.RouteUnknown, route, "the second flag set file is not there yet")

			// an unchanged poll
			before, gen := fake.Counts(), generation(harness)

			harness.poll(t)

			after := fake.Counts()
			assert.Positive(t, after.Requests-before.Requests)
			assert.Equal(t, gen, generation(harness), "nothing changed: no generation is built")

			if tt.wantNoBodies {
				assert.Zero(t, after.Bodies-before.Bodies, "no file is downloaded: the server said not modified")
				assert.Positive(t, after.NotModified-before.NotModified)
			} else {
				assert.Positive(t, after.Bodies-before.Bodies, "a server without validators sends the files again")
				assert.Zero(t, after.NotModified)
			}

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

			// a flag set file that the server stops serving keeps its flags, and the status shows the problem
			gen = generation(harness)

			fake.Delete("flagsets/one.yaml")
			harness.poll(t)

			got, route = harness.value("key-one")
			assert.Equal(t, flagruntime.RouteFlagSet, route)
			assert.EqualValues(t, 10, got)
			assert.Equal(t, gen, generation(harness), "no generation is built for a problem")

			invalid := harness.core.Status().FlagSources.Data.Invalid
			require.Len(t, invalid, 1)
			assert.Equal(t, "web/flagsets/one.yaml", invalid[0].File)
			assert.True(t, invalid[0].KeptPrevious)

			// and it follows when the file is back
			fake.Put("flagsets/one.yaml", []byte(setFileOne))
			fake.Put("flags/a.yaml", flagsYAML(11))
			harness.poll(t)
			harness.awaitGeneration(t, gen+1)

			got, _ = harness.value("key-one")
			assert.EqualValues(t, 11, got)
			assert.Empty(t, harness.core.Status().FlagSources.Data.Invalid)

			got, _ = harness.value("key-two")
			assert.EqualValues(t, 2, got)

			sink.assertClientSpanCount(t, fake.Counts().Requests, httpToken(), "PLANTED-HTTP-TOKEN")
			assertNoURLSecret(t, sink)
		})
	}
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

// A server that accepts a request and never answers it holds nothing but its own flag sets, with the default timeouts
// of
// the connection (the request ends after 20 seconds: the test never waits for that). The flag set on the server that
// answers is updated at once, pass after pass, and the one on the hung server keeps what it served until the server
// answers. The hung server gets one request, not one for each pass.
func TestE2E_FlagSourcesHTTPHungServerHoldsOnlyItsOwnFlagSets(t *testing.T) {
	t.Parallel()

	fast, slow := httpfake.New(httpfake.ETag), httpfake.New(httpfake.ETag)
	fastSrv, slowSrv := httptest.NewServer(fast), httptest.NewServer(slow)
	t.Cleanup(fastSrv.Close)
	t.Cleanup(slowSrv.Close)

	fast.Put("flags/a.yaml", flagsYAML(1))
	fast.Put("sets/one.yaml", []byte(setFileOne))
	slow.Put("flags/b.yaml", flagsYAML(2))
	slow.Put("sets/two.yaml", []byte(setTwo))

	hookURL, _ := hookServer(t)
	opts := secretOptions(map[string]string{httpTokenEnv: httpToken(), hookEnv: hookURL})
	deps, harness := newDeps(t, opts)

	doc := "version: 2\nconnections:\n  fast:\n" + httpConn(fastSrv.URL, "") + "  slow:\n" + httpConn(slowSrv.URL, "") +
		flagTail(httpSources("fast", "sets/one.yaml")+httpSources("slow", "sets/two.yaml"), "")

	harness.start(t, parse(t, doc, opts), deps)
	harness.settle(t)
	first := harness.awaitFirstPull(t)

	got, _ := harness.value("key-two")
	assert.EqualValues(t, 2, got)

	release := slow.Hang()
	t.Cleanup(release)

	// the pass of the hung server starts, and its request is in flight: the next passes never ask again
	slow.Put("flags/b.yaml", flagsYAML(6))
	harness.tick(t, 2)

	for gen, value := first+1, 5; value <= 7; gen, value = gen+1, value+1 {
		fast.Put("flags/a.yaml", flagsYAML(value))
		harness.tick(t, 1)
		harness.awaitGenerationWithin(t, gen, hungBound)

		got, _ = harness.value("key-one")
		assert.EqualValues(t, value, got, "the flag set on the server that answers follows at each pass")

		got, _ = harness.value("key-two")
		assert.EqualValues(t, 2, got, "the flag set on the hung server keeps what it served")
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
	assert.Equal(t, uint64(2), hung[0].Attempts, "the first pass, and the one whose request waits: none piles up")

	// the request that waited is answered, and its pass ends with what the server holds now
	release()
	harness.awaitGeneration(t, first+4)

	got, _ = harness.value("key-two")
	assert.EqualValues(t, 6, got)
}

// A redirect to another origin is refused: the credentials never leave for the other server, which sees no request.
func TestE2E_FlagSourcesHTTPRedirectToAnotherOrigin(t *testing.T) {
	t.Parallel()

	other := httpfake.New(httpfake.ETag)
	otherSrv := httptest.NewServer(other)
	t.Cleanup(otherSrv.Close)

	other.Put("flags/a.yaml", flagsYAML(1))
	other.Put("sets/one.yaml", []byte(setFileOne))

	home := httpfake.New(httpfake.ETag)
	homeSrv := httptest.NewServer(home)
	t.Cleanup(homeSrv.Close)

	home.Redirect("sets/one.yaml", otherSrv.URL+"/sets/one.yaml")

	hookURL, _ := hookServer(t)
	opts := secretOptions(map[string]string{httpTokenEnv: httpToken(), hookEnv: hookURL})
	deps, harness := newDeps(t, opts)

	doc := "version: 2\nconnections:\n  web:\n" + httpConn(homeSrv.URL, "") +
		flagTail(httpSources("web", "sets/one.yaml"), "")

	harness.start(t, parse(t, doc, opts), deps)
	harness.settle(t)

	_, route := harness.value("key-one")
	assert.Equal(t, flagruntime.RouteUnknown, route, "nothing is served from the other origin")
	assert.Positive(t, home.Counts().Requests)
	assert.Zero(t, other.Counts().Requests, "the other origin was never asked")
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

			hookURL, _ := hookServer(t)
			opts := secretOptions(map[string]string{httpTokenEnv: httpToken(), hookEnv: hookURL})
			opts.ReadFile = os.ReadFile
			deps, harness := newDeps(t, opts)

			doc := "version: 2\nconnections:\n  web:\n" + httpConn(srv.URL, more) +
				flagTail(httpSources("web", "sets/one.yaml"), "")

			harness.start(t, parse(t, doc, opts), deps)
			harness.settle(t)

			if tt.withCA {
				harness.awaitGeneration(t, 1)
			}

			_, route := harness.value("key-one")
			assert.Equal(t, tt.wantRoute, route)
			assert.Equal(t, tt.wantFailures, harness.core.Status().FlagSources.Source.Failures)
		})
	}
}

// The request limit of an http connection counts the reads of the flag set file and the flag files together: a flag
// set whose request is refused keeps what it served, is listed with the reason, and recovers on a later poll; the
// refusals are counted for the connection.
func TestE2E_FlagSourcesHTTPRequestLimit(t *testing.T) {
	t.Parallel()

	fake := httpfake.New(httpfake.ETag)
	srv := httptest.NewServer(fake)
	t.Cleanup(srv.Close)

	clk := &steppedClock{}
	clk.at.Store(clock.Now().UnixNano())

	fake.Put("flags/a.yaml", flagsYAML(1))
	fake.Put("sets/one.yaml", []byte(setFileOne))

	hookURL, _ := hookServer(t)
	opts := secretOptions(map[string]string{httpTokenEnv: httpToken(), hookEnv: hookURL})
	deps, harness := newDeps(t, opts)
	deps.Now = clk.Now

	doc := "version: 2\nconnections:\n  web:\n" + httpConn(srv.URL, "    maxRequestsPerSecond: "+strconv.Itoa(2)+"\n") +
		flagTail(httpSources("web", "sets/one.yaml"), "")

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
		Connection: "web", MaxPerSecond: 2, Refused: status.RequestLimits[0].Refused,
	}, status.RequestLimits[0])
	assert.Positive(t, status.RequestLimits[0].Refused)

	got, _ := harness.value("key-one")
	assert.EqualValues(t, 1, got, "what was served stays while the requests are refused")

	// a second later the bucket is full again
	clk.Advance(2 * time.Second)
	harness.poll(t)
	harness.awaitGeneration(t, 2)

	got, _ = harness.value("key-one")
	assert.EqualValues(t, 7, got)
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
	assert.Contains(t, err.Error(), "flagSets.sources[0].prefix")
	assert.Contains(t, err.Error(), "cannot be listed")
}

func httpToken() string {
	return "Bearer " + testsecret.Decode("UExBTlRFRC1IVFRQLVRPS0VOLTQ3MTE=")
}
