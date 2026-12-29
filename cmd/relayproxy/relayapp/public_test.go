package relayapp_test

import (
	"bufio"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/api"
	"github.com/blackbirdworks/semaphore/internal/relay/corehttp"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/testhelpers/testclient"
)

const (
	publicFlag    = "pub"
	privateFlag   = flagKey
	evalBody      = `{"evaluationContext":{"key":"u"},"defaultValue":0}`
	contextBody   = `{"evaluationContext":{"key":"u"}}`
	collectorPath = "/v1/data/collector"
)

const (
	anonymousBulkPath = "/ofrep/v1/evaluate/flags"
	adminValidatePath = "/admin/v1/flags/validate"
	infoPath          = "/info"
	bannerText        = "Semaphore Relay Proxy"
	bannerArt         = "█▀ █▀▀ █▀▄▀█ ▄▀█ █▀█ █ █ █▀█ █▀█ █▀▀\n▄█ ██▄ █ ▀ █ █▀█ █▀▀ █▀█ █▄█ █▀▄ ██▄\n"
	bulkBody          = `{"context":{"targetingKey":"u"}}`
	headerAPIKey      = "X-Api-Key"
	headerAccept      = "Accept"
	headerContentType = "Content-Type"
	mimeJSON          = "application/json"
)

const (
	openSet     = "open"
	openObject  = "flags-open"
	otherObject = "flags-other"
)

const opsListeners = "server:\n  listeners:\n    - {name: api, address: \":1031\"}\n" +
	"    - {name: ops, address: \":1032\", role: ops}\n"

const (
	wsPath  = "/stream/v1/ws/flag/change"
	ssePath = "/stream/v1/sse/flag/change"
)

const refreshPath = "/admin/v1/retriever/refresh"

const (
	rotatedKey   = "66666666-6666-4666-8666-666666666666"
	otherSetName = "other-set"
	otherSetKey  = "77777777-7777-4777-8777-777777777777"
	otherFlags   = "flags-other-set"
)

const (
	ofrepBody     = `{"context":{"targetingKey":"u"}}`
	directSetFile = "apiKeys: [" + tenantKey + "]\nflags:\n  - {key: flags/a.yaml}\n"
)

// streamClient is a client of the change streams: it reads what the relay sends until it is closed.
type streamClient struct {
	events chan string
	closed chan error
	// received counts every message the client got.
	received atomic.Int64
}

// keysOf returns the sorted keys of the object at the path of a JSON body.
func keysOf(t *testing.T, body, path string) []string {
	t.Helper()

	var doc map[string]jsontext.Value
	require.NoError(t, json.Unmarshal([]byte(body), &doc, jsonkit.Lenient()))

	var inner map[string]jsontext.Value
	require.NoError(t, json.Unmarshal(doc[path], &inner, jsonkit.Lenient()))

	keys := slices.AppendSeq(make([]string, 0, len(inner)), maps.Keys(inner))

	slices.Sort(keys)

	return keys
}

func collectorBody(keys ...string) string {
	events := make([]string, 0, len(keys))
	for _, key := range keys {
		events = append(events, `{"kind":"feature","contextKind":"user","userKey":"u","creationDate":1,"key":"`+key+
			`","variation":"v","value":1,"default":0}`)
	}

	return `{"meta":{"app":"x"},"events":[` + strings.Join(events, ",") + `]}`
}

func notPublicLine(count int) string {
	return fmt.Sprintf(`semaphore_events_dropped_total{reason="not_public"} %d`, count)
}

func droppedNotPublic(t *testing.T, rig *relayRig) string {
	t.Helper()

	_, metrics := get(t, rig.opsURL+"/metrics", nil)

	for line := range strings.SplitSeq(metrics, "\n") {
		if strings.HasPrefix(line, `semaphore_events_dropped_total{reason="not_public"}`) {
			return line
		}
	}

	return ""
}

// A caller without a key is a caller of the public flags only: on every endpoint that accepts it, it can not read or
// write anything about a flag that is not public (the flag f of the flag set with a key), and the answer for a private
// flag is the one of a flag that does not exist.
func TestRunKeylessCallerSeesOnlyThePublicFlags(t *testing.T) {
	t.Parallel()

	rig := startRelay(t, &rigOptions{inProcess: true, extra: "auth:\n  adminKeys: [" + adminKey + "]\n"})
	rig.awaitGeneration(1)

	rig.store.publishDocs(publicSets(openSet), map[string]string{
		flagsObject: flagYAML(1), openObject: flagYAMLOf(publicFlag, 7),
	})
	rig.poll()

	tests := []struct {
		name   string
		method string
		path   string
		body   string
		// wantContains and wantAbsent are texts the body has and does not have; wantKeys are the keys of the flags
		// object of the body, when it has one
		wantContains []string
		wantAbsent   []string
		wantKeys     []string
		wantStatus   int
		// onOps says that the ops listener serves the path.
		onOps bool
	}{
		{
			name: "the single evaluation of a private flag", method: http.MethodPost, path: "/v1/feature/f/eval",
			body: evalBody, wantStatus: http.StatusOK, wantContains: []string{`"errorCode":"FLAG_NOT_FOUND"`},
		},
		{
			name: "the single evaluation of a public flag", method: http.MethodPost, path: "/v1/feature/pub/eval",
			body: evalBody, wantStatus: http.StatusOK, wantContains: []string{`"value":7`},
		},
		{
			name: "all the flags", method: http.MethodPost, path: pathAllFlags, body: contextBody,
			wantStatus: http.StatusOK, wantKeys: []string{publicFlag},
		},
		{
			name: "the change hashes", method: http.MethodGet, path: pathChange,
			wantStatus: http.StatusOK, wantKeys: []string{publicFlag},
		},
		{
			name: "the configuration, asked for both flags", method: http.MethodPost, path: pathConfig,
			body: `{"flags":["f","pub"]}`, wantStatus: http.StatusOK, wantKeys: []string{publicFlag},
		},
		{
			name: "the manifest, served by the ops listener", method: http.MethodGet, path: "/openfeature/v0/manifest",
			wantStatus: http.StatusOK, wantAbsent: []string{`"f"`}, onOps: true,
		},
		{
			name: "the OFREP evaluation of a private flag", method: http.MethodPost, path: evalPath, body: bulkBody,
			wantStatus: http.StatusNotFound, wantContains: []string{`"errorCode":"FLAG_NOT_FOUND"`},
		},
		{
			name: "the OFREP bulk evaluation", method: http.MethodPost, path: anonymousBulkPath, body: bulkBody,
			wantStatus: http.StatusOK, wantContains: []string{`"key":"pub"`}, wantAbsent: []string{`"key":"f"`},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var (
				status int
				body   string
			)

			base := rig.url
			if tt.onOps {
				base = rig.opsURL
			}

			if tt.method == http.MethodGet {
				status, body = get(t, base+tt.path, http.Header{headerAccept: {mimeJSON}})
			} else {
				status, body = doRequest(t, tt.method, base+tt.path, tt.body, jsonHeader())
			}

			assert.Equal(t, tt.wantStatus, status)

			for _, want := range tt.wantContains {
				assert.Contains(t, body, want)
			}

			for _, absent := range tt.wantAbsent {
				assert.NotContains(t, body, absent)
			}

			if tt.wantKeys != nil {
				assert.Equal(t, tt.wantKeys, keysOf(t, body, "flags"))
			}
		})
	}
}

// The collector of a caller without a key: the events of a private flag are dropped and counted, and the answer keeps
// the shape it always has.
func TestRunKeylessCollectorDropsTheEventsOfPrivateFlags(t *testing.T) {
	t.Parallel()

	rig := startRelay(t, &rigOptions{inProcess: true, extra: "auth:\n  adminKeys: [" + adminKey + "]\n"})
	rig.awaitGeneration(1)

	rig.store.publishDocs(publicSets(openSet), map[string]string{
		flagsObject: flagYAML(1), openObject: flagYAMLOf(publicFlag, 7),
	})
	rig.poll()

	assert.Equal(
		t,
		`semaphore_events_dropped_total{reason="not_public"} 0`,
		droppedNotPublic(t, rig),
		"nothing dropped yet",
	)

	status, body := doRequest(
		t,
		http.MethodPost,
		rig.url+collectorPath,
		collectorBody(privateFlag, publicFlag, "nope"),
		jsonHeader(),
	)
	assert.Equal(t, http.StatusOK, status)
	assert.Contains(t, body, `"ingestedContentCount"`)
	assert.Equal(t, notPublicLine(2), droppedNotPublic(t, rig),
		"the events of the private flag and of the flag that does not exist, counted")

	// a caller with the key of the flag set is not restricted to the public flags: nothing more is dropped
	keyed := http.Header{headerAPIKey: {tenantKey}, headerContentType: {mimeJSON}}
	status, _ = doRequest(t, http.MethodPost, rig.url+collectorPath, collectorBody(privateFlag), keyed)
	assert.Equal(t, http.StatusOK, status)
	assert.Equal(t, notPublicLine(2), droppedNotPublic(t, rig))
}

func jsonHeader() http.Header { return http.Header{headerContentType: {mimeJSON}} }

// pollNext is poll for a relay that already polled: the reader waits for its tick, the first round signal was taken.
func (r *relayRig) pollNext(gen uint64) {
	r.store.t.Helper()

	select {
	case r.sched.release <- struct{}{}:
	case <-time.After(waitBound):
		require.FailNow(r.store.t, "the reader is not waiting for a tick")
	}

	select {
	case <-r.sched.entered:
	case <-time.After(waitBound):
		require.FailNow(r.store.t, "the reader did not end its next round")
	}

	r.awaitGeneration(gen)
}

// infoPublic is the public status of /info.
func (r *relayRig) infoPublic(t *testing.T) string {
	t.Helper()

	status, body := get(t, r.opsURL+infoPath, http.Header{headerAccept: {mimeJSON}})
	require.Equal(t, http.StatusOK, status)

	_, after, found := strings.Cut(body, `"public":`)
	require.True(t, found, "/info has the status of the public flags")

	end := strings.Index(after, "}")
	require.GreaterOrEqual(t, end, 0)

	return after[:end+1]
}

// publicSets are the flag sets of the tests: the tenant, with its key, and flag sets without keys.
func publicSets(open ...string) []flagspec.FlagSet {
	sets := make([]flagspec.FlagSet, 0, 1+len(open))
	sets = append(
		sets,
		flagspec.FlagSet{Name: tenantSet, Sources: []string{flagsObject}, APIKeys: []string{tenantKey}},
	)

	for _, name := range open {
		sets = append(sets, flagspec.FlagSet{Name: name, Sources: []string{map[string]string{
			openSet: openObject, "other": otherObject,
		}[name]}})
	}

	return sets
}

// A flag set published without API keys is public: a request without a key is served by it, and only by it. A wrong key
// is refused, the admin endpoints stay closed, and the public flags follow the published generations: withdrawn when
// the last public flag set gets a key.
func TestRunServesThePublicFlags(t *testing.T) {
	t.Parallel()

	rig := startRelay(t, &rigOptions{extra: "auth:\n  adminKeys: [" + adminKey + "]\n"})
	rig.awaitGeneration(1)

	status, _ := rig.evaluate("")
	assert.Equal(t, http.StatusUnauthorized, status, "no flag set is public yet: a request without a key is refused")
	assert.JSONEq(t, `{"sets":[],"flags":0,"present":false}`, rig.infoPublic(t))

	// generation 2 publishes a flag set without keys
	rig.store.publishDocs(
		publicSets(openSet),
		map[string]string{flagsObject: flagYAML(1), openObject: flagYAML(100)},
	)
	rig.poll()

	status, value := rig.evaluate("")
	assert.Equal(t, http.StatusOK, status, "a request without a key is served")
	assert.InDelta(t, 100, value, 0, "by the public flags")

	status, value = rig.evaluate(tenantKey)
	assert.Equal(t, http.StatusOK, status, "a request with the key behaves as before")
	assert.InDelta(t, 1, value, 0, "and gets the flags of its flag set")

	status, _ = rig.evaluate("33333333-3333-4333-8333-333333333333")
	assert.Equal(t, http.StatusUnauthorized, status, "a wrong key never falls back to the public flags")

	status, body := doRequest(t, http.MethodPost, rig.url+anonymousBulkPath, bulkBody, jsonHeader())
	assert.Equal(t, http.StatusOK, status, "the bulk evaluation is served without a key")
	assert.Contains(t, body, `"key":"`+flagKey+`"`)

	status, _ = doRequest(t, http.MethodPost, rig.opsURL+adminValidatePath, "{}", http.Header{})
	assert.Equal(t, http.StatusUnauthorized, status, "a request without a key never reaches the admin endpoints")

	status, _ = doRequest(
		t,
		http.MethodPost,
		rig.opsURL+adminValidatePath,
		"{}",
		http.Header{headerAPIKey: {tenantKey}},
	)
	assert.Equal(t, http.StatusUnauthorized, status, "the key of a flag set is no admin key")

	assert.JSONEq(t, `{"sets":["open"],"flags":1,"present":true}`, rig.infoPublic(t))

	// generation 3 changes the public flags: no restart, no reload of the file
	rig.store.publishDocs(
		publicSets(openSet),
		map[string]string{flagsObject: flagYAML(1), openObject: flagYAML(101)},
	)
	rig.pollNext(3)

	status, value = rig.evaluate("")
	assert.Equal(t, http.StatusOK, status)
	assert.InDelta(t, 101, value, 0)

	// generation 4 gives the flag set a key: nothing is public any more
	rig.store.publishDocs([]flagspec.FlagSet{
		{Name: tenantSet, Sources: []string{flagsObject}, APIKeys: []string{tenantKey}},
		{
			Name:    openSet,
			Sources: []string{openObject},
			APIKeys: []string{testsecret.Decode("NTU1NTU1NTUtNTU1NS00NTU1LTg1NTUtNTU1NTU1NTU1NTU1")},
		},
	}, map[string]string{flagsObject: flagYAML(1), openObject: flagYAML(101)})
	rig.pollNext(4)

	status, _ = rig.evaluate("")
	assert.Equal(t, http.StatusUnauthorized, status, "the flags are not public any more")
	assert.JSONEq(t, `{"sets":[],"flags":0,"present":false}`, rig.infoPublic(t))
}

// With no flag set published without keys, every request needs a key.
func TestRunWithoutPublicFlagsNeedsAKey(t *testing.T) {
	t.Parallel()

	rig := startRelay(t, &rigOptions{})
	rig.awaitGeneration(1)

	status, _ := rig.evaluate("")
	assert.Equal(t, http.StatusUnauthorized, status)

	status, _ = doRequest(t, http.MethodPost, rig.url+anonymousBulkPath, bulkBody, jsonHeader())
	assert.Equal(t, http.StatusUnauthorized, status)
}

// hideBanner keeps the banner out of the standard output; the default prints it.
func TestRunHideBanner(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		extra      string
		wantBanner bool
	}{
		{name: "the default prints the banner", wantBanner: true},
		{name: "hideBanner keeps it out", extra: "server:\n  hideBanner: true\n"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := startRelay(t, &rigOptions{extra: tt.extra})
			rig.awaitGeneration(1)

			assert.Equal(t, tt.wantBanner, strings.Contains(rig.stdout.String(), bannerText))
			assert.Equal(t, tt.wantBanner, strings.Contains(rig.stdout.String(), bannerArt), "the SEMAPHORE art")
		})
	}
}

// startWithOps starts a relay from a file with an api and an ops listener; the ops listener is open from the start.
func startWithOps(t *testing.T, extra string) (*relayRig, string) {
	t.Helper()

	return startWithOpsMode(t, extra, false)
}

// startWithOpsMode is [startWithOps] with in-process evaluation on or off.
func startWithOpsMode(t *testing.T, extra string, inProcess bool) (*relayRig, string) {
	t.Helper()

	ops, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = ops.Close() })

	rig := startRelay(t, &rigOptions{
		extra:         opsListeners + extra,
		inProcess:     inProcess,
		serverOptions: []api.Option{api.WithMonitoringListener(ops)},
	})
	rig.awaitGeneration(1)

	rig.opsURL = "http://" + ops.Addr().String()

	return rig, rig.opsURL
}

// The profiler is served by the ops listener when the file asks for it, and never by the api listener.
func TestRunServesPprofOnTheOpsListenerOnly(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		extra        string
		wantOps      int
		wantAPI      int
		wantOpsProbe int
	}{
		{
			name: "enabled", extra: "  ops: {pprof: {enabled: true}}\n",
			wantOps: http.StatusOK, wantAPI: http.StatusNotFound, wantOpsProbe: http.StatusOK,
		},
		{
			name:         "off by default",
			wantOps:      http.StatusNotFound,
			wantAPI:      http.StatusNotFound,
			wantOpsProbe: http.StatusOK,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig, opsURL := startWithOps(t, tt.extra)

			status, _ := get(t, opsURL+"/debug/pprof/cmdline", nil)
			assert.Equal(t, tt.wantOps, status, "the ops listener")

			status, _ = get(t, rig.url+"/debug/pprof/cmdline", nil)
			assert.Equal(t, tt.wantAPI, status, "the api listener never serves it")

			status, _ = get(t, rig.url+"/debug/pprof/", nil)
			assert.Equal(t, http.StatusNotFound, status, "the index of the api listener")

			status, _ = get(t, opsURL+readyPath, nil)
			assert.Equal(t, tt.wantOpsProbe, status, "the probes stay on the ops listener")
		})
	}
}

// The event stream of the file is advertised by the bulk evaluation, and the validate limits cut the bodies.
func TestRunAppliesTheStreamAndValidateSettings(t *testing.T) {
	t.Parallel()

	rig := startRelay(t, &rigOptions{extra: "auth:\n  adminKeys: [" + adminKey + "]\n" +
		"server:\n  streams: {sse: {enabled: true, publicUrl: \"https://flags.example.com\", inactivityDelaySec: 45}}\n" +
		"  validateFlags: {maxJsonBodySize: 1KiB}\n"})
	rig.awaitGeneration(1)

	// a flag set without keys is public: a client without a key is served
	rig.store.publishDocs(publicSets(openSet), map[string]string{
		flagsObject: flagYAML(1), openObject: flagYAML(100),
	})
	rig.poll()

	status, body := doRequest(t, http.MethodPost, rig.url+anonymousBulkPath, bulkBody,
		http.Header{headerAPIKey: {tenantKey}, headerContentType: {mimeJSON}})
	assert.Equal(t, http.StatusOK, status)
	assert.Contains(
		t,
		body,
		`"eventStreams":[{"type":"sse","url":"https://flags.example.com/stream/v1/sse/flag/change?apiKey=`+
			tenantKey+`","inactivityDelaySec":45}]`,
	)

	status, body = doRequest(t, http.MethodPost, rig.url+anonymousBulkPath, bulkBody, jsonHeader())
	assert.Equal(t, http.StatusOK, status)
	assert.Contains(
		t,
		body,
		`"eventStreams":[{"type":"sse","url":"https://flags.example.com/stream/v1/sse/flag/change",`+
			`"inactivityDelaySec":45}]`,
		"an anonymous client gets the URL without a key",
	)

	headers := http.Header{headerAPIKey: {adminKey}, headerContentType: {mimeJSON}}

	status, body = doRequest(
		t,
		http.MethodPost,
		rig.opsURL+adminValidatePath,
		`{"x":"`+strings.Repeat("a", 2<<10)+`"}`,
		headers,
	)
	assert.Equal(t, http.StatusRequestEntityTooLarge, status)
	assert.JSONEq(t, `{"message":"request body too large (max 1.0 KiB for json)"}`, body)

	status, _ = doRequest(t, http.MethodPost, rig.opsURL+adminValidatePath, `{"x":1}`, headers)
	assert.NotEqual(t, http.StatusRequestEntityTooLarge, status, "a small body is read")
}

func dialWebsocket(t *testing.T, base, key string) *streamClient {
	t.Helper()

	target := "ws" + strings.TrimPrefix(base, "http") + wsPath
	if key != "" {
		target += "?apiKey=" + key
	}

	conn, resp, err := (&websocket.Dialer{}).DialContext(t.Context(), target, nil)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = conn.Close() })

	client := &streamClient{events: make(chan string, 16), closed: make(chan error, 1)}
	ponged := make(chan struct{}, 1)

	conn.SetPongHandler(func(string) error {
		select {
		case ponged <- struct{}{}:
		default:
		}

		return nil
	})

	go func() {
		for {
			_, msg, readErr := conn.ReadMessage()
			if readErr != nil {
				client.closed <- readErr

				return
			}

			client.received.Add(1)

			client.events <- string(msg)
		}
	}()

	// the relay answers a ping only from the loop that reads the socket, which it enters after the socket got its
	// baseline: the pong tells that the socket is registered and was given the state it is at, so a change that the
	// test makes after this call is a change the socket gets (and none before it is)
	//idioms:allow wallclock: socket deadline uses Go runtime poller clock
	require.NoError(t, conn.WriteControl(websocket.PingMessage, nil, time.Now().Add(waitBound)))

	select {
	case <-ponged:
	case <-time.After(waitBound):
		require.FailNow(t, "the relay did not answer the ping of the websocket")
	}

	return client
}

func dialSSE(t *testing.T, base, key string) *streamClient {
	t.Helper()

	target := base + ssePath
	if key != "" {
		target += "?apiKey=" + key
	}

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, target, http.NoBody)
	require.NoError(t, err)

	resp, err := testclient.New(t).Do(req)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = resp.Body.Close() })

	client := &streamClient{events: make(chan string, 16), closed: make(chan error, 1)}

	go func() {
		scanner := bufio.NewScanner(resp.Body)
		for scanner.Scan() {
			if line := scanner.Text(); strings.HasPrefix(line, "data:") {
				client.received.Add(1)

				client.events <- line
			}
		}

		client.closed <- scanner.Err()
	}()

	return client
}

func (c *streamClient) awaitEvent(t *testing.T, want string) {
	t.Helper()

	select {
	case got := <-c.events:
		assert.Contains(t, got, want)
	case err := <-c.closed:
		require.FailNow(t, "the stream was closed before the change", "%v", err)
	case <-time.After(waitBound):
		require.FailNow(t, "the change did not arrive")
	}
}

// awaitClosed waits for the end of the stream.
func (c *streamClient) awaitClosed(t *testing.T) {
	t.Helper()

	select {
	case closeErr := <-c.closed:
		t.Logf("the stream ended: %v", closeErr)
	case <-time.After(waitBound):
		require.FailNow(t, "the stream was not closed")
	}
}

// A client without a key gets the changes of the public flags, on the websocket and on the SSE stream, as a client with
// a key gets the ones of its flag set. When a generation withdraws the public flags (their flag set gets a key) the
// clients without a key are closed at once and get nothing more. A client with a key is never touched.
func TestRunClosesThePublicStreamsWhenTheFlagsAreWithdrawn(t *testing.T) {
	t.Parallel()

	// the changes of the generations 1 and 2 are held back by the hook until the four clients are registered: the
	// clients connected at the state of generation 2, so none is told of generation 1 (older), and the clients of the
	// flag sets that generation 2 changed are told of it (the swap of their state is delivered); the counts below are
	// exact
	held := make(chan struct{})
	rig := startRelay(t, &rigOptions{
		// the checks below read the definition of a flag in the message: only a relay that serves them sends them
		inProcess: true,
		extra:     "auth:\n  adminKeys: [" + adminKey + "]\n",
		broadcast: func(change flagruntime.Change) {
			if change.Generation <= 2 {
				<-held
			}
		},
	})
	t.Cleanup(func() {
		select {
		case <-held:
		default:
			close(held)
		}
	})

	rig.awaitGeneration(1)

	rig.store.publishDocs(publicSets(openSet), map[string]string{
		flagsObject: flagYAML(1), openObject: flagYAML(100),
	})
	rig.poll()

	keylessWS, keylessSSE := dialWebsocket(t, rig.url, ""), dialSSE(t, rig.url, "")
	keyedWS, keyedSSE := dialWebsocket(t, rig.url, tenantKey), dialSSE(t, rig.url, tenantKey)

	rig.awaitOpen(t, corehttp.ClientCounts{Websocket: 2, SSE: 2}, "the four clients are registered")

	close(held)

	// generation 1: the flag set with the key, older than the state of its clients: nothing is sent; generation 2: the
	// public flags, the swap of the state of the clients without a key
	keylessWS.awaitEvent(t, `"v":100`)
	keylessSSE.awaitEvent(t, "refetchEvaluation")

	// generation 3: the public flags change, nothing else does
	rig.store.publishDocs(publicSets(openSet), map[string]string{
		flagsObject: flagYAML(1), openObject: flagYAML(101),
	})
	rig.pollNext(3)

	keylessWS.awaitEvent(t, `"v":101`)
	keylessSSE.awaitEvent(t, "refetchEvaluation")

	// generation 4: the public flag set gets a key, and the flag set of the key changes
	rig.store.publishDocs([]flagspec.FlagSet{
		{Name: tenantSet, Sources: []string{flagsObject}, APIKeys: []string{tenantKey}},
		{
			Name:    openSet,
			Sources: []string{openObject},
			APIKeys: []string{testsecret.Decode("NTU1NTU1NTUtNTU1NS00NTU1LTg1NTUtNTU1NTU1NTU1NTU1")},
		},
	}, map[string]string{flagsObject: flagYAML(2), openObject: flagYAML(101)})
	rig.pollNext(4)

	keylessWS.awaitClosed(t)
	keylessSSE.awaitClosed(t)
	keyedWS.awaitEvent(t, `"v":2`)
	keyedSSE.awaitEvent(t, "refetchEvaluation")

	// exact counts: the clients without a key got the changes of the generations 2 and 3, the ones with a key that of the
	// generation 4 (generation 1 is older than the state they connected at)
	assert.Equal(t, int64(2), keylessWS.received.Load(), "messages of the websocket client without a key")
	assert.Equal(t, int64(2), keylessSSE.received.Load(), "messages of the SSE client without a key")
	assert.Equal(t, int64(1), keyedWS.received.Load(), "messages of the websocket client with a key")
	assert.Equal(t, int64(1), keyedSSE.received.Load(), "messages of the SSE client with a key")
	rig.awaitOpen(t, corehttp.ClientCounts{Websocket: 1, SSE: 1}, "the streams that are open")
}

// The answer of a refresh is about what the relay serves: the evaluation that follows it already sees the new value.
func TestRunRefreshAnswersWhatIsServed(t *testing.T) {
	t.Parallel()

	rig := startRelay(t, &rigOptions{extra: "auth:\n  adminKeys: [" + adminKey + "]\n"})
	rig.awaitGeneration(1)

	headers := http.Header{headerAPIKey: {adminKey}}

	for _, generation := range []int{2, 3} {
		value := float64(generation)

		rig.store.publish(generation)

		status, body := doRequest(t, http.MethodPost, rig.opsURL+refreshPath, "", headers)
		require.Equal(t, http.StatusOK, status, body)
		assert.JSONEq(t, fmt.Sprintf(
			`{"result":"updated","generation":%d,"refreshed":true,"changed":true,"applied":true,"appliedGeneration":%d}`,
			generation,
			generation,
		), body)

		status, got := rig.evaluate(tenantKey)
		assert.Equal(t, http.StatusOK, status)
		assert.InDelta(t, value, got, 0, "the evaluation after the refresh serves the new generation")
	}
}

// keyedSets are the flag sets with keys: the tenant with the given keys, and another flag set with its own key.
func keyedSets(tenantKeys ...string) []flagspec.FlagSet {
	return []flagspec.FlagSet{
		{Name: tenantSet, Sources: []string{flagsObject}, APIKeys: tenantKeys},
		{Name: otherSetName, Sources: []string{otherFlags}, APIKeys: []string{otherSetKey}},
	}
}

// An open stream has the rights of a new request. A rotation with an overlap window (the old and the new key both
// valid) disconnects nobody; when the old key goes, the streams opened with it end at once and get none of the later
// changes, and the streams of the other key of the flag set and of the other flag set are not touched; a flag set that
// is withdrawn ends its streams.
func TestRunClosesTheStreamsOfARevokedKey(t *testing.T) {
	t.Parallel()

	// the changes of the generations 1 and 2 are held back by the hook until the clients are registered: the clients
	// connected at the state of generation 2: the clients of the flag set that generation 2 created are told of it, the
	// swap of their state, and none is told of generation 1 (older); the counts below are exact
	held := make(chan struct{})
	rig := startRelay(t, &rigOptions{
		// the checks below read the definition of a flag in the message: only a relay that serves them sends them
		inProcess: true,
		extra:     "auth:\n  adminKeys: [" + adminKey + "]\n",
		broadcast: func(change flagruntime.Change) {
			if change.Generation <= 2 {
				<-held
			}
		},
	})
	t.Cleanup(func() {
		select {
		case <-held:
		default:
			close(held)
		}
	})

	rig.awaitGeneration(1)

	// generation 2: the other flag set exists
	rig.store.publishDocs(keyedSets(tenantKey), map[string]string{flagsObject: flagYAML(1), otherFlags: flagYAML(10)})
	rig.poll()

	oldWS, oldSSE := dialWebsocket(t, rig.url, tenantKey), dialSSE(t, rig.url, tenantKey)
	otherWS, otherSSE := dialWebsocket(t, rig.url, otherSetKey), dialSSE(t, rig.url, otherSetKey)

	rig.awaitOpen(t, corehttp.ClientCounts{Websocket: 2, SSE: 2}, "the four clients are registered")

	close(held)

	otherWS.awaitEvent(t, `"v":10`)
	otherSSE.awaitEvent(t, "refetchEvaluation")

	// generation 3: the new key is added, the old one is still valid, and the flag changes: nobody is disconnected
	rig.store.publishDocs(
		keyedSets(tenantKey, rotatedKey), map[string]string{flagsObject: flagYAML(2), otherFlags: flagYAML(10)},
	)
	rig.pollNext(3)

	oldWS.awaitEvent(t, `"v":2`)
	oldSSE.awaitEvent(t, "refetchEvaluation")

	rig.awaitOpen(t, corehttp.ClientCounts{Websocket: 2, SSE: 2}, "the overlap closes nobody")

	// generation 4: the old key goes and the flag changes: the streams of the old key end before the change
	rig.store.publishDocs(
		keyedSets(rotatedKey), map[string]string{flagsObject: flagYAML(3), otherFlags: flagYAML(10)},
	)
	rig.pollNext(4)

	oldWS.awaitClosed(t)
	oldSSE.awaitClosed(t)

	assert.Equal(t, int64(1), oldWS.received.Load(), "the websocket of the old key got the change of the overlap")
	assert.Equal(t, int64(1), oldSSE.received.Load(), "the SSE stream of the old key got the change of the overlap")
	rig.awaitOpen(t, corehttp.ClientCounts{Websocket: 1, SSE: 1}, "the streams that are open")

	status, _ := rig.evaluate(tenantKey)
	assert.Equal(t, http.StatusUnauthorized, status, "a new request with the old key is refused as well")

	// the new key opens a stream, and the other flag set goes: generation 5 withdraws it
	newWS := dialWebsocket(t, rig.url, rotatedKey)

	rig.awaitOpen(t, corehttp.ClientCounts{Websocket: 2, SSE: 1}, "the client of the new key is registered")

	rig.store.publishDocs(
		keyedSets(rotatedKey)[:1], map[string]string{flagsObject: flagYAML(4)},
	)
	rig.pollNext(5)

	otherWS.awaitClosed(t)
	otherSSE.awaitClosed(t)
	newWS.awaitEvent(t, `"v":4`)

	assert.Equal(t, int64(1), otherWS.received.Load(), "the other flag set did not change after its first change")
	assert.Equal(t, int64(1), otherSSE.received.Load())
	rig.awaitOpen(t, corehttp.ClientCounts{Websocket: 1, SSE: 0}, "the streams that are open")
}

// A flag key that two public flag sets define is never served from the second one: the file that held it keeps it, the
// other flag set file is invalid, /info names it, and the relay goes on with the last good content.
func TestRunKeepsTheFirstPublicFlagSetWhenAnotherDefinesTheSameFlag(t *testing.T) {
	t.Parallel()

	rig := startRelay(t, &rigOptions{extra: "auth:\n  adminKeys: [" + adminKey + "]\n"})
	rig.awaitGeneration(1)

	rig.store.publishDocs(
		publicSets(openSet),
		map[string]string{flagsObject: flagYAML(1), openObject: flagYAML(100)},
	)
	rig.poll()

	status, value := rig.evaluate("")
	require.Equal(t, http.StatusOK, status)
	assert.InDelta(t, 100, value, 0)

	// a second public flag set defines the flag f too: it is invalid, and a refresh makes no new generation
	rig.store.publishDocs(publicSets(openSet, "other"), map[string]string{
		flagsObject: flagYAML(1), openObject: flagYAML(100), otherObject: flagYAML(5),
	})

	status, body := doRequest(t, http.MethodPost, rig.opsURL+"/admin/v1/retriever/refresh", "",
		http.Header{headerAPIKey: {adminKey}})
	require.Equal(t, http.StatusOK, status, body)
	assert.Contains(t, body, `"result":"not_modified"`)

	status, value = rig.evaluate("")
	assert.Equal(t, http.StatusOK, status, "the relay keeps serving")
	assert.InDelta(t, 100, value, 0)

	status, info := get(t, rig.opsURL+infoPath, http.Header{headerAccept: {mimeJSON}})
	require.Equal(t, http.StatusOK, status)
	assert.Contains(t, info, "a flag key of the public flag sets")
	assert.NotContains(t, rig.stderr.String(), tenantKey)
}

// The plain form of the bootstrap file: the `flags` section names the flag files, and there is no flag set file
// anywhere. With no API key the flag set is public; a changed flag file and a new one below the prefix are served
// after one pass.
func TestRunServesTheFlagsSectionWithNoFlagSetFile(t *testing.T) {
	t.Parallel()

	rig := startRelay(t, &rigOptions{
		plain:  "flags:\n  sources:\n    - {connection: " + connName + ", prefix: flags/}\n",
		direct: func(s *store) { s.put("flags/a.yaml", []byte(flagYAML(1))) },
	})
	rig.awaitGeneration(1)

	status, value := rig.evaluate("")
	assert.Equal(t, http.StatusOK, status, "a request with no key is served by the public flag set")
	assert.InDelta(t, 1, value, 0)

	// a changed flag file and a new one below the prefix: both are served after one pass
	rig.store.put("flags/a.yaml", []byte(flagYAML(2)))
	rig.store.put("flags/b.yaml", []byte(flagYAMLOf("g", 7)))
	rig.store.gen++
	rig.poll()

	_, value = rig.evaluate("")
	assert.InDelta(t, 2, value, 0)

	status, body := doRequest(t, http.MethodPost, rig.url+"/ofrep/v1/evaluate/flags/g", ofrepBody, http.Header{
		headerContentType: {mimeJSON},
	})
	assert.Equal(t, http.StatusOK, status)
	assert.Contains(t, body, `"value":7`)
}

// With apiKeys in the section the flag set is private: a request with no key is refused, the key is served.
func TestRunServesTheFlagsSectionWithKeys(t *testing.T) {
	t.Parallel()

	rig := startRelay(t, &rigOptions{
		plain: "flags:\n  sources:\n    - {connection: " + connName + ", key: flags/a.yaml}\n" +
			"  apiKeys: [" + tenantKey + "]\n",
		direct: func(s *store) { s.put("flags/a.yaml", []byte(flagYAML(1))) },
	})
	rig.awaitGeneration(1)

	status, _ := rig.evaluate("")
	assert.Equal(t, http.StatusUnauthorized, status)

	status, value := rig.evaluate(tenantKey)
	assert.Equal(t, http.StatusOK, status)
	assert.InDelta(t, 1, value, 0)
}

// A client of a public flag set (no key) that was told of a new configuration asks for it with the tag it holds and the
// flagConfigEtag of the notification: a default relay, whose own poll is far away, checks its flag sources and answers
// the new flags (as a caller with a key is answered), never a 304 of the old state.
func TestRunKeylessBulkNamingANewConfigurationIsAnsweredFresh(t *testing.T) {
	t.Parallel()

	rig := startRelay(t, &rigOptions{})
	rig.awaitGeneration(1)

	rig.store.publishDocs(publicSets(openSet), map[string]string{flagsObject: flagYAML(1), openObject: flagYAML(100)})
	rig.poll()

	bulk := func(query string, held string) (int, string, string) {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, rig.url+anonymousBulkPath+query,
			strings.NewReader(bulkBody))
		require.NoError(t, err)

		req.Header.Set(headerContentType, mimeJSON)

		if held != "" {
			req.Header.Set("If-None-Match", held)
		}

		resp, err := rig.client.Do(req)
		require.NoError(t, err)

		defer func() { require.NoError(t, resp.Body.Close()) }()

		data, err := io.ReadAll(resp.Body)
		require.NoError(t, err)

		return resp.StatusCode, string(data), resp.Header.Get("ETag")
	}

	status, body, tag := bulk("", "")
	require.Equal(t, http.StatusOK, status)
	require.Contains(t, body, `"value":100`)
	require.NotEmpty(t, tag)

	// the flag file changes; the poll of the relay does not come (the rig releases it on the test's word only)
	rig.store.publishDocs(publicSets(openSet), map[string]string{flagsObject: flagYAML(1), openObject: flagYAML(101)})

	status, body, _ = bulk("?flagConfigEtag=made-up-new-configuration", tag)
	assert.Equal(t, http.StatusOK, status, "the new configuration is fetched, not answered with a 304")
	assert.Contains(t, body, `"value":101`)
}
