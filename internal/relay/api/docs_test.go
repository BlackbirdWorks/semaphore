package api_test

import (
	"bufio"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/danielgtaylor/huma/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/internal/relay/api"
	"github.com/blackbirdworks/semaphore/internal/relay/handler/semaphore"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
	"github.com/blackbirdworks/semaphore/testhelpers/fixture"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
	"github.com/blackbirdworks/semaphore/testhelpers/testclient"
)

const (
	emptyEventsBody     = `{"events":[]}`
	openAPIVersion      = "3.1.0"
	swaggerOpenapiJSON  = "/swagger/openapi.json"
	versionNineNineNine = "v9.9.9"
)

// swaggerDocument is what the tests read of the OpenAPI document.
type swaggerDocument struct {
	OpenAPI    string                    `json:"openapi" yaml:"openapi"`
	Paths      map[string]map[string]any `json:"paths"   yaml:"paths"`
	Components struct {
		Schemas map[string]any `json:"schemas" yaml:"schemas"`
	} `json:"components" yaml:"components"`
	Info struct {
		Version string `json:"version" yaml:"version"`
	} `json:"info"    yaml:"info"`
	Servers []any `json:"servers" yaml:"servers"`
}

// watchedListener hands out connections and keeps the first read deadline the server sets on the first of them:
// before it reads the request, so before any handler (and huma) could set one. It is the read timeout of the server
// itself, the zero time (no deadline) when the server has none.
type watchedListener struct {
	net.Listener

	first      time.Time
	mu         sync.Mutex
	accepted   bool
	firstIsSet bool
}

type watchedConn struct {
	net.Conn

	listener *watchedListener
}

// deadlineRecorder is a response writer that records the read deadlines that are set on the connection (huma sets
// them through the writer, following Unwrap): it shows what the registered routes ask of the server.
type deadlineRecorder struct {
	*httptest.ResponseRecorder

	// err is returned by SetReadDeadline: nil when the connection accepts the deadline.
	err       error
	deadlines []time.Time
}

// byteCounter counts the bytes that are written to it.
type byteCounter struct{ n int }

// newDocsServer builds a server with the Swagger UI enabled and returns the handlers of its main and ops listeners
// (the ops one is nil without an ops port).
func newDocsServer(t *testing.T, monitoringPort int) (http.Handler, http.Handler) {
	t.Helper()
	conf := testConfig(t)
	conf.settings.Version = versionNineNineNine
	conf.settings.Swagger = true
	conf.settings.MonitoringPort = monitoringPort
	flagsetManager := newDefaultFlags(t, nil)
	conf.flags = flagsetManager
	t.Cleanup(flagsetManager.Close)
	srv := newTestServer(t, conf, &service.Services{Metrics: newModeMetrics(t)}, newTestLogger(t).Slog)

	return srv.Handler(), srv.OpsHandler()
}

// Test_Swagger checks the documents that the Swagger UI displays. The ops listener serves them, the main listener
// never does and a relay without an ops listener serves none. The document describes the whole API (the client
// endpoints and the ops endpoints), carries the
// version of the relay proxy and advertises no server, so that "Try it out" calls the origin of the page. The first
// requests of every document, sent at once, all get the same complete bytes: huma renders a document on its first
// request into a variable it shares, the server renders them before it serves (run with -race).
func Test_Swagger(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		wantPaths      []string
		monitoringPort int
		concurrent     int
	}{
		{
			name:      "no ops listener",
			wantPaths: nil,
		},
		{
			name: "ops listener", monitoringPort: 18080,
			wantPaths: []string{healthPath, info, metricsPath, v1Allflags, adminV1Flags},
		},
		{
			name:           "first requests",
			monitoringPort: 18080,
			concurrent:     8,
			wantPaths:      []string{healthPath, v1Allflags, adminV1Flags},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mainHandler, handler := newDocsServer(t, tt.monitoringPort)

			// the main listener serves no document and no Swagger UI
			for _, docPath := range []string{swaggerOpenapiJSON, swaggerIndexHTML, "/swagger/openapi.yaml"} {
				rec := httptest.NewRecorder()
				mainHandler.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, docPath, nil))
				assert.Equal(t, http.StatusNotFound, rec.Code, docPath)
			}

			if handler == nil {
				return
			}

			if tt.concurrent > 0 {
				assertConcurrentDocuments(t, handler, tt.concurrent, tt.wantPaths)

				return
			}

			assertSwaggerDocument(t, handler, tt.wantPaths)
		})
	}
}

// swaggerDocumentURLs are the document of every URL, with the exact OpenAPI version it has: the native one is 3.1,
// the downgrades are 3.0.
func swaggerDocumentURLs() []struct{ path, wantVersion string } {
	return []struct{ path, wantVersion string }{
		{swaggerOpenapiJSON, openAPIVersion},
		{"/swagger/openapi-3.0.json", "3.0.3"},
		{"/swagger/openapi.yaml", openAPIVersion},
		{"/swagger/openapi-3.0.yaml", "3.0.3"},
	}
}

// fetchSwaggerBodies requests every document concurrent times at once and returns the bodies by path.
func fetchSwaggerBodies(t *testing.T, handler http.Handler, paths []string, concurrent int) map[string][]string {
	t.Helper()

	var (
		wg     sync.WaitGroup
		mu     sync.Mutex
		bodies = map[string][]string{}
	)

	for _, path := range paths {
		for range concurrent {
			wg.Go(func() {
				rec := httptest.NewRecorder()
				handler.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, nil))
				assert.Equal(t, http.StatusOK, rec.Code)
				mu.Lock()

				bodies[path] = append(bodies[path], rec.Body.String())
				mu.Unlock()
			})
		}
	}

	wg.Wait()

	return bodies
}

// assertConcurrentDocuments checks that the first requests of every document, sent at once, all get the same
// complete bytes.
func assertConcurrentDocuments(t *testing.T, handler http.Handler, concurrent int, wantPaths []string) {
	t.Helper()

	documents := swaggerDocumentURLs()
	paths := make([]string, 0, len(documents))

	for _, d := range documents {
		paths = append(paths, d.path)
	}

	bodies := fetchSwaggerBodies(t, handler, paths, concurrent)

	for _, document := range documents {
		path := document.path
		require.Len(t, bodies[path], concurrent)
		// the document is complete: it parses, it is OpenAPI 3 with the version of the relay proxy and it
		// has the operations
		var doc swaggerDocument
		if strings.HasSuffix(path, ".json") {
			require.NoError(t, json.Unmarshal([]byte(bodies[path][0]), &doc, jsonkit.Lenient()), path)
		} else {
			require.NoError(t, yaml.Unmarshal([]byte(bodies[path][0]), &doc), path)
		}

		assert.Equal(t, versionNineNineNine, doc.Info.Version, path)
		assert.Equal(t, document.wantVersion, doc.OpenAPI, path)

		for _, p := range wantPaths {
			assert.Contains(t, doc.Paths, p, path)
		}

		for _, body := range bodies[path] {
			assert.Equal(t, bodies[path][0], body, path)
		}
	}
}

// assertSwaggerDocument checks the native JSON document: version, no server, the operations and the schemas.
func assertSwaggerDocument(t *testing.T, handler http.Handler, wantPaths []string) {
	t.Helper()

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, swaggerOpenapiJSON, nil))
	require.Equal(t, http.StatusOK, rec.Code)

	var doc swaggerDocument
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &doc, jsonkit.Lenient()))
	assert.Equal(t, versionNineNineNine, doc.Info.Version)
	assert.Equal(t, openAPIVersion, doc.OpenAPI)
	assert.Empty(t, doc.Servers)

	for _, path := range wantPaths {
		assert.Contains(t, doc.Paths, path)
	}

	assert.Contains(t, doc.Components.Schemas, "HealthResponse")
	assert.Contains(t, doc.Components.Schemas, "AllFlagRequest")
	// the schemas of the error model of huma are not used by any operation
	assert.NotContains(t, doc.Components.Schemas, "ErrorModel")
	assert.NotContains(t, doc.Components.Schemas, "ErrorDetail")
}

func (l *watchedListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, fmt.Errorf("accept: %w", err)
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	if l.accepted {
		return conn, nil
	}

	l.accepted = true

	return &watchedConn{Conn: conn, listener: l}, nil
}

// firstDeadline returns the first read deadline set on the first connection, and whether there was one.
func (l *watchedListener) firstDeadline() (time.Time, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()

	return l.first, l.firstIsSet
}

func (c *watchedConn) SetReadDeadline(t time.Time) error {
	c.listener.mu.Lock()
	if !c.listener.firstIsSet {
		c.listener.first, c.listener.firstIsSet = t, true
	}
	c.listener.mu.Unlock()

	err := c.Conn.SetReadDeadline(t)
	if err != nil {
		return fmt.Errorf("set read deadline: %w", err)
	}

	return nil
}

func (d *deadlineRecorder) SetReadDeadline(deadline time.Time) error {
	d.deadlines = append(d.deadlines, deadline)

	return d.err
}

// Test_Upload checks the read of the body on the routes that read their own body (the data collector and the flag
// configuration), through the whole chain of middleware.
//   - The read deadline that the registered routes set is recorded (huma sets it through the writer, following
//     Unwrap): the read timeout of the server counted from the start of the read when it is on, a cleared (zero)
//     deadline when the option disables it, never huma's default of 5 seconds. This is the mechanism, checked in
//     every row without waiting for anything.
//   - When the timeout is on, a stalled upload (the headers announce a body that never arrives in full) is ended by
//     the server end to end: it answers 408 or closes the connection. The pass condition is the outcome: a
//     client-side timeout fails the test, the generous client deadline only keeps a hang from blocking it.
func Test_Upload(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		path         string
		timeout      time.Duration
		wantDeadline bool // a deadline of the length of the timeout is set, else it is cleared
		wantEnded    bool // the stalled upload is ended by the server
	}{
		{
			name: "collector timeout", path: v1DataCollector, timeout: 100 * time.Millisecond,
			wantDeadline: true, wantEnded: true,
		},
		{
			name: "configuration timeout", path: v1FlagConfiguration, timeout: 100 * time.Millisecond,
			wantDeadline: true, wantEnded: true,
		},
		{name: "collector no timeout", path: v1DataCollector},
		{name: "configuration no timeout", path: v1FlagConfiguration},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			// the mechanism
			conf := testConfig(t)
			flagsetManager := newDefaultFlags(t, nil)
			conf.flags = flagsetManager
			t.Cleanup(flagsetManager.Close)
			srv := newTestServer(t, conf, &service.Services{}, newTestLogger(t).Slog,
				api.WithReadTimeout(tt.timeout))
			req := httptest.NewRequestWithContext(
				t.Context(),
				http.MethodPost,
				tt.path,
				strings.NewReader(emptyEventsBody),
			)
			req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)

			rec := &deadlineRecorder{ResponseRecorder: httptest.NewRecorder()}
			// real time on purpose: huma sets the deadline from the real clock, and the network deadlines are enforced
			// by the runtime poller, not by clock.Now.
			//idioms:allow wallclock: measures real wall-clock elapsed duration
			before := time.Now()

			srv.Handler().ServeHTTP(rec, req)

			//idioms:allow wallclock: measures real wall-clock elapsed duration
			after := time.Now()

			require.NotEmpty(
				t,
				rec.deadlines,
				"the route set no read deadline: the chain hides the connection from huma",
			)

			first := rec.deadlines[0]
			if tt.wantDeadline {
				assert.False(
					t,
					first.Before(before.Add(tt.timeout)),
					"the deadline is the read timeout from the start of the read",
				)
				assert.False(t, first.After(after.Add(tt.timeout)), "the deadline is not later than the read timeout")
			} else {
				assert.True(t, first.IsZero(), "the deadline is cleared: no bound on the read, got %v", first)
			}

			// the listener of the server: its connections get a read deadline only when the server has a read timeout
			// (a request of a client that does not stall is served in both cases). The length of the timeout is
			// asserted above and by the stalled upload below; here only whether the server arms a deadline is, and the
			// deadline counts from the accept of the connection: a short one would cut a request of a client that the
			// scheduler of a loaded machine did not run for that long (Post: EOF), so a timeout that is on is a long one.
			serveTimeout := tt.timeout
			if serveTimeout > 0 {
				serveTimeout = time.Minute
			}

			var watched *watchedListener

			base := startWrappedServer(t, testConfig(t), func(ln net.Listener) net.Listener {
				watched = &watchedListener{Listener: ln}

				return watched
			}, api.WithReadTimeout(serveTimeout), api.WithReadHeaderTimeout(serveTimeout))
			postReq, err := http.NewRequestWithContext(
				t.Context(),
				http.MethodPost,
				base+tt.path,
				strings.NewReader(emptyEventsBody),
			)
			require.NoError(t, err)
			postReq.Header.Set("Content-Type", protocol.MIMEApplicationJSON)

			//idioms:allow wallclock: measures real wall-clock elapsed duration
			beforeServe := time.Now()
			resp, err := testclient.New(t).Do(postReq)
			//idioms:allow wallclock: measures real wall-clock elapsed duration
			afterServe := time.Now()

			require.NoError(t, err)
			require.NoError(t, resp.Body.Close())
			require.Equal(t, http.StatusOK, resp.StatusCode)

			first, set := watched.firstDeadline()
			require.True(t, set, "the server sets a read deadline when it starts to read a request")

			if tt.wantDeadline {
				assert.False(
					t,
					first.Before(beforeServe.Add(serveTimeout)),
					"the server read deadline is at least ReadTimeout (%v), got %v",
					serveTimeout,
					first,
				)
				assert.False(
					t,
					first.After(afterServe.Add(serveTimeout)),
					"the server read deadline is at most ReadTimeout (%v), got %v",
					serveTimeout,
					first,
				)
			} else {
				assert.True(
					t,
					first.IsZero(),
					"the server clears its read deadline when ReadTimeout is 0, got %v",
					first,
				)
			}

			if !tt.wantEnded {
				return
			}

			// the outcome, end to end
			baseURL := startFixtureServer(t, testConfig(t), api.WithReadTimeout(tt.timeout))
			conn, err := (&net.Dialer{Timeout: 5 * time.Second}).DialContext(
				t.Context(),
				protocol.NetworkTCP,
				baseURL[len("http://"):],
			)
			require.NoError(t, err)
			//nolint:errcheck // best-effort cleanup in test teardown
			t.Cleanup(func() { _ = conn.Close() })

			_, err = fmt.Fprintf(conn, "POST %s HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\n"+
				"Content-Length: 100000\r\n\r\n{\"events\":[", tt.path)
			require.NoError(t, err, "the request was sent in full")
			//idioms:allow wallclock: socket deadline uses Go runtime poller clock
			require.NoError(t, conn.SetReadDeadline(time.Now().Add(30*time.Second)))
			line, err := bufio.NewReader(conn).ReadString('\n')

			var netErr net.Error
			require.False(t, errors.As(err, &netErr) && netErr.Timeout(), "the server never ended the stalled upload")

			if err == nil {
				assert.Contains(t, line, "408", "the answer to a stalled upload is a 408")

				return
			}
			// the server closed the connection (EOF, or a reset when it closes with data unread)
			assert.True(t, errors.Is(err, io.EOF) || errors.Is(err, syscall.ECONNRESET), "unexpected error: %v", err)
		})
	}
}

// TestBodyOpts checks the options of the operations that read their own body: the size limit it is given, the read
// bound by the timeout it is given, and no validation by huma (the handler decodes the body).
func TestBodyOpts(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		timeout     time.Duration
		wantTimeout time.Duration
		maxBody     int64
		wantBody    int64
	}{
		{name: "disabled by the operator", timeout: 0, wantTimeout: -1, maxBody: 0, wantBody: -1},
		{
			name: "the default read timeout", timeout: 30 * time.Second, wantTimeout: 30 * time.Second,
			maxBody: 0, wantBody: -1,
		},
		{name: "a short read timeout", timeout: time.Second, wantTimeout: time.Second, maxBody: 0, wantBody: -1},
		{name: "a body limit", timeout: time.Second, wantTimeout: time.Second, maxBody: 4096, wantBody: 4096},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			op := &huma.Operation{}
			semaphore.BodyOpts(op, tt.timeout, tt.maxBody)
			assert.Equal(t, tt.wantTimeout, op.BodyReadTimeout)
			assert.Equal(t, tt.wantBody, op.MaxBodyBytes)
			assert.True(t, op.SkipValidateBody)
		})
	}
}

// TestSettings_CollectorMaxBodyBytes checks the limit of the body of the data collector through the whole chain: a
// body up to the limit is read and handled, a larger one is refused with a 413 before it is read to the end and
// before the handler sees it (nothing is queued), and the refusal writes no more than one log line. Zero is the
// default limit.
func TestSettings_CollectorMaxBodyBytes(t *testing.T) {
	t.Parallel()

	const (
		mib      = 1 << 20
		wantOver = http.StatusRequestEntityTooLarge
	)

	// a body of exactly size bytes: one tracking event whose details are padded
	body := func(size int) string {
		const head, tail = `{"events":[{"kind":"tracking","key":"k","trackingEventDetails":{"p":"`, `"}}]}`

		return head + strings.Repeat("x", size-len(head)-len(tail)) + tail
	}

	tests := []struct {
		name         string
		limit        int64
		size         int
		wantStatus   int
		wantIngested int
	}{
		{name: "a body at the limit is accepted", limit: 4096, size: 4096, wantStatus: http.StatusOK, wantIngested: 1},
		{name: "a body one byte over the limit is refused", limit: 4096, size: 4097, wantStatus: wantOver},
		{
			name:         "a body of 1 MiB is accepted by the default limit",
			limit:        0,
			size:         mib,
			wantStatus:   http.StatusOK,
			wantIngested: 1,
		},
		{
			name: "a body at the default limit of 16 MiB is accepted", limit: 0, size: 16 * mib,
			wantStatus: http.StatusOK, wantIngested: 1,
		},
		{name: "a body one byte over the default limit is refused", limit: 0, size: 16*mib + 1, wantStatus: wantOver},
		{name: "a negative limit is the default limit", limit: -1, size: 16*mib + 1, wantStatus: wantOver},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			conf := testConfig(t)
			conf.settings.CollectorMaxBodyBytes = tt.limit
			flagsetManager := newDefaultFlags(t, nil)
			conf.flags = flagsetManager
			t.Cleanup(flagsetManager.Close)

			metrics, err := metric.NewMetrics()
			require.NoError(t, err)

			// the lines of the default level: the debug dump of the request is off
			logger, logs := slogutil.NewObserver(slog.LevelInfo)
			srv := newTestServer(t, conf, &service.Services{Metrics: metrics}, logger)
			req := httptest.NewRequestWithContext(
				t.Context(), http.MethodPost, v1DataCollector, strings.NewReader(body(tt.size)))
			req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)

			rec := httptest.NewRecorder()
			srv.Handler().ServeHTTP(rec, req)

			assert.Equal(t, tt.wantStatus, rec.Code)
			assert.LessOrEqual(t, len(logs.All()), 1, "a refusal writes at most one line")

			if tt.wantStatus != http.StatusOK {
				assert.NotContains(t, rec.Body.String(), "ingestedContentCount")

				return
			}

			var got struct {
				Ingested int `json:"ingestedContentCount"`
			}

			require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &got, jsonkit.Lenient()))
			assert.Equal(t, tt.wantIngested, got.Ingested)
		})
	}
}

// TestSettings_CollectorMaxEvents checks the limit of events of a request of the data collector through the whole
// chain: a request of up to the limit is handled whole, a larger one is refused with a 413 and the message of the
// refusal names the limit, and zero is the default limit. The refusal has the shape of the refusal for the size.
func TestSettings_CollectorMaxEvents(t *testing.T) {
	t.Parallel()

	const defaultLimit = 20000

	body := func(events int) string {
		return `{"events":[` + strings.Repeat(
			`{"kind":"tracking","key":"k"},`,
			events-1,
		) + `{"kind":"tracking","key":"k"}]}`
	}

	tests := []struct {
		name         string
		wantMessage  string
		limit        int
		events       int
		wantStatus   int
		wantIngested int
	}{
		{name: "a request at the limit is accepted", limit: 3, events: 3, wantStatus: http.StatusOK, wantIngested: 3},
		{
			name: "a request one event over the limit is refused", limit: 3, events: 4,
			wantStatus:  http.StatusRequestEntityTooLarge,
			wantMessage: "collectEvalData: too many events in the request: the limit is 3",
		},
		{
			name: "the default limit takes 20000 events", limit: 0, events: defaultLimit,
			wantStatus: http.StatusOK, wantIngested: defaultLimit,
		},
		{
			name: "the default limit refuses 20001 events", limit: 0, events: defaultLimit + 1,
			wantStatus:  http.StatusRequestEntityTooLarge,
			wantMessage: "collectEvalData: too many events in the request: the limit is 20000",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			conf := testConfig(t)
			conf.settings.CollectorMaxEvents = tt.limit
			flagsetManager := newDefaultFlags(t, nil)
			conf.flags = flagsetManager
			t.Cleanup(flagsetManager.Close)

			metrics, err := metric.NewMetrics()
			require.NoError(t, err)

			logger, logs := slogutil.NewObserver(slog.LevelInfo)
			srv := newTestServer(t, conf, &service.Services{Metrics: metrics}, logger)
			req := httptest.NewRequestWithContext(
				t.Context(), http.MethodPost, v1DataCollector, strings.NewReader(body(tt.events)))
			req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)

			rec := httptest.NewRecorder()
			srv.Handler().ServeHTTP(rec, req)

			assert.Equal(t, tt.wantStatus, rec.Code)
			assert.LessOrEqual(t, len(logs.All()), 1, "a refusal writes at most one line")

			if tt.wantStatus != http.StatusOK {
				assert.JSONEq(t, `{"message":"`+tt.wantMessage+`"}`, rec.Body.String())

				return
			}

			var got struct {
				Ingested int `json:"ingestedContentCount"`
			}

			require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &got, jsonkit.Lenient()))
			assert.Equal(t, tt.wantIngested, got.Ingested)
		})
	}
}

// TestOpenAPIJSON compares the document generated from the registered operations with the committed copy: a change of
// the API shows in the review. UPDATE_FIXTURES=1 rewrites the file.
func TestOpenAPIJSON(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		fixture string
	}{
		{name: "document", fixture: "openapi.json"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := api.OpenAPIJSON()
			require.NoError(t, err)

			fixture.Assert(t, fixturesFS, tt.fixture, got)
		})
	}
}

// The operations the public flags can reach document an optional key: the key schemes they accept, and the empty
// requirement next to them, with the note that says why. The admin operations keep a required key.
func TestOpenAPIOptionalKey(t *testing.T) {
	t.Parallel()

	const (
		header = "ApiKeyAuth"
		xKey   = "XApiKeyAuth"
		bearer = "BearerAuth"
		query  = "ApiKeyQueryAuth"
	)

	both := [][]string{{header}, {xKey}, {}}
	want := map[string][][]string{
		"allFlags": both, "collectEvalData": both, "flagChange": both, "flagConfiguration": both, "flagEval": both,
		"ofrepBulkEvaluate": {{xKey}, {bearer}, {}}, "ofrepEvaluate": {{xKey}, {bearer}, {}},
		"getManifest":        {{header}, {}},
		"sseFlagChange":      {{xKey}, {bearer}, {query}, {}},
		"wsFlagChange":       {{xKey}, {bearer}, {query}, {}},
		"wsFlagChangeLegacy": {{xKey}, {bearer}, {query}, {}},
		// the admin operations: a key is required
		"validateFlags":    {{header}},
		"retrieverRefresh": {{header}},
		"usageTotals":      {{header}}, "usageFlag": {{header}}, "usageLastUsed": {{header}}, "usageUnused": {{header}},
	}

	got := map[string][][]string{}
	noted := map[string]bool{}

	for _, operation := range openAPIOperations(t) {
		if len(operation.Security) == 0 {
			continue
		}

		got[operation.OperationID] = securityNames(operation)
		noted[operation.OperationID] = strings.Contains(operation.Description, "a flag set file has no API keys")
	}

	assert.Equal(t, want, got, "the security of every operation that has one")

	for _, operation := range openAPIOperations(t) {
		for _, param := range operation.Parameters {
			assert.False(t, param.In == "query" && param.Name == "apiKey",
				"%s declares the key as a parameter and as a security scheme", operation.OperationID)
		}
	}

	for operationID, requirements := range got {
		hasEmpty := slices.ContainsFunc(requirements, func(names []string) bool { return len(names) == 0 })

		assert.Equal(t, hasEmpty, noted[operationID], "the note of "+operationID+" says what its security says")
	}
}

// openAPIOperations lists every operation of the document.
func openAPIOperations(t *testing.T) []*huma.Operation {
	t.Helper()

	document, err := api.OpenAPI()
	require.NoError(t, err)

	var operations []*huma.Operation

	for _, item := range document.Paths {
		for _, operation := range []*huma.Operation{item.Get, item.Post, item.Put, item.Delete} {
			if operation != nil {
				operations = append(operations, operation)
			}
		}
	}

	return operations
}

// securityNames returns the sorted scheme names of every security requirement of the operation.
func securityNames(operation *huma.Operation) [][]string {
	requirements := make([][]string, 0, len(operation.Security))

	for _, requirement := range operation.Security {
		names := slices.AppendSeq(make([]string, 0, len(requirement)), maps.Keys(requirement))

		slices.Sort(names)

		requirements = append(requirements, names)
	}

	return requirements
}

// TestSettings_EvaluationMaxBodyBytes checks the limit of the body of the evaluation routes through the whole chain,
// for each of the four routes: a body up to the limit is served, one byte over is refused (413; OFREP has no 413 in
// its document and keeps its 400), the setting raises and lowers the limit, and zero is the default of 64 KiB. A body
// that announces its size over the limit is refused before one byte of it is read.
func TestSettings_EvaluationMaxBodyBytes(t *testing.T) {
	t.Parallel()

	const kib = 1 << 10

	ofrepBody := func(size int) string {
		const head, tail = `{"context":{"targetingKey":"u","p":"`, `"}}`

		return head + strings.Repeat("x", size-len(head)-len(tail)) + tail
	}
	goffBody := func(size int) string {
		const head, tail = `{"evaluationContext":{"key":"u","p":"`, `"}}`

		return head + strings.Repeat("x", size-len(head)-len(tail)) + tail
	}

	// the status of a body over the limit: OFREP has no 413 (its document defines 400 for a request that can not be
	// read, and the answer keeps that status), the routes of GO Feature Flag answer 413
	routes := []struct {
		body     func(size int) string
		name     string
		path     string
		wantOver int
	}{
		{name: "OFREP evaluation of one flag", path: ofrepEvaluateTestFlag, body: ofrepBody,
			wantOver: http.StatusBadRequest},
		{name: "OFREP bulk evaluation", path: bulkPath, body: ofrepBody,
			wantOver: http.StatusBadRequest},
		{name: "GO Feature Flag eval", path: v1FeatureTest, body: goffBody, wantOver: http.StatusRequestEntityTooLarge},
		{name: "GO Feature Flag allflags", path: v1Allflags, body: goffBody,
			wantOver: http.StatusRequestEntityTooLarge},
	}

	limits := []struct {
		name  string
		limit int64
		size  int
		over  bool
	}{
		{name: "default limit, at the limit", limit: 0, size: 64 * kib},
		{name: "default limit, one byte over", limit: 0, size: 64*kib + 1, over: true},
		{name: "raised limit, over the default", limit: 128 * kib, size: 100 * kib},
		{name: "raised limit, one byte over", limit: 128 * kib, size: 128*kib + 1, over: true},
		{name: "lowered limit, at the limit", limit: kib, size: kib},
		{name: "lowered limit, one byte over", limit: kib, size: kib + 1, over: true},
	}

	for _, route := range routes {
		for _, tt := range limits {
			t.Run(route.name+", "+tt.name, func(t *testing.T) {
				t.Parallel()

				conf := testConfig(t)
				conf.settings.EvaluationMaxBodyBytes = tt.limit
				flagsetManager := newDefaultFlags(t, nil)
				conf.flags = flagsetManager
				t.Cleanup(flagsetManager.Close)

				metrics, err := metric.NewMetrics()
				require.NoError(t, err)

				srv := newTestServer(t, conf, &service.Services{Metrics: metrics}, nil)
				read := &byteCounter{}
				body := io.TeeReader(strings.NewReader(route.body(tt.size)), read)
				req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, route.path, body)
				req.ContentLength = int64(tt.size)
				req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)

				rec := httptest.NewRecorder()
				srv.Handler().ServeHTTP(rec, req)

				if !tt.over {
					assert.Equal(t, http.StatusOK, rec.Code, rec.Body.String())

					return
				}

				assert.Equal(t, route.wantOver, rec.Code, rec.Body.String())
				assert.Zero(t, read.n, "an announced body over the limit is not read")
			})
		}
	}
}

func (c *byteCounter) Write(p []byte) (int, error) {
	c.n += len(p)

	return len(p), nil
}

// TestSettings_EvaluationMaxBodyBytes_ClosesTheConnection: a body that announces a size over the limit is refused
// without being read, and the answer says Connection: close, so a client that behaves does not send another request
// on that connection. A client that keeps writing its body can still see a reset: that is what net/http does with a
// body it refused unread, and the relay does not read bodies to avoid it. The request is sent as a header only (no
// body bytes), so the test sees the answer and not a reset.
func TestSettings_EvaluationMaxBodyBytes_ClosesTheConnection(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		path       string
		wantStatus int
	}{
		{name: "OFREP evaluation of one flag", path: ofrepEvaluateTestFlag, wantStatus: http.StatusBadRequest},
		{name: "OFREP bulk evaluation", path: bulkPath, wantStatus: http.StatusBadRequest},
		{name: "GO Feature Flag eval", path: v1FeatureTest, wantStatus: http.StatusRequestEntityTooLarge},
		{name: "GO Feature Flag allflags", path: v1Allflags, wantStatus: http.StatusRequestEntityTooLarge},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			conf := testConfig(t)
			flagsetManager := newDefaultFlags(t, nil)
			conf.flags = flagsetManager
			t.Cleanup(flagsetManager.Close)

			metrics, err := metric.NewMetrics()
			require.NoError(t, err)

			relay := newTestServer(t, conf, &service.Services{Metrics: metrics}, nil)
			srv := httptest.NewServer(relay.Handler())
			t.Cleanup(srv.Close)

			conn, err := (&net.Dialer{}).DialContext(t.Context(), "tcp", srv.Listener.Addr().String())
			require.NoError(t, err)
			//nolint:errcheck // best-effort cleanup in test teardown
			t.Cleanup(func() { _ = conn.Close() })
			//idioms:allow wallclock: socket deadline uses Go runtime poller clock
			require.NoError(t, conn.SetDeadline(time.Now().Add(10*time.Second)))

			_, err = fmt.Fprintf(conn, "POST %s HTTP/1.1\r\nHost: relay\r\nContent-Type: application/json\r\n"+
				"Content-Length: %d\r\n\r\n", tt.path, 1<<20)
			require.NoError(t, err)

			resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
			require.NoError(t, err)

			//nolint:errcheck // best-effort cleanup in defer
			defer func() { _ = resp.Body.Close() }()

			assert.Equal(t, tt.wantStatus, resp.StatusCode)
			assert.True(t, resp.Close, "the answer says Connection: close")
		})
	}
}

// The description of the two websocket routes says what a message carries: the definitions of the flags only where the
// relay serves them (server.inProcessEvaluation).
func TestSwagger_WebsocketDescription(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name             string
		want             string
		notWant          string
		withoutInProcess bool
	}{
		{name: "in-process evaluation on", want: "with their definitions", notWant: "no definitions"},
		{
			name: "in-process evaluation off", withoutInProcess: true,
			want: "no definitions", notWant: "with their definitions",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			conf := testConfig(t)
			conf.settings.Swagger = true
			conf.settings.MonitoringPort = 18081
			conf.withoutInProcess = tt.withoutInProcess
			flagsetManager := newDefaultFlags(t, nil)
			conf.flags = flagsetManager
			t.Cleanup(flagsetManager.Close)

			srv := newTestServer(t, conf, &service.Services{}, newTestLogger(t).Slog)

			rec := httptest.NewRecorder()
			srv.OpsHandler().ServeHTTP(rec,
				httptest.NewRequestWithContext(t.Context(), http.MethodGet, swaggerOpenapiJSON, nil))
			require.Equal(t, http.StatusOK, rec.Code)

			var doc swaggerDocument
			require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &doc, jsonkit.Lenient()))

			for _, path := range []string{"/stream/v1/ws/flag/change", "/ws/v1/flag/change"} {
				//nolint:errcheck // optional type assertion in test fake or helper
				description, _ := doc.Paths[path]["get"].(map[string]any)["description"].(string)
				assert.Contains(t, description, tt.want, path)
				assert.NotContains(t, description, tt.notWant, path)
			}
		})
	}
}
