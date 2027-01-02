package requestlog_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/blackbirdworks/huma-middleware/middleware/accesslog"
	"github.com/blackbirdworks/huma-middleware/middleware/logging"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/internal/relay/helper"
	"github.com/blackbirdworks/semaphore/internal/relay/requestlog"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/slogkit"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
	"github.com/blackbirdworks/semaphore/testhelpers/mock"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

const (
	clientError       = "Client error"
	fromRequest       = "from-request"
	fromResponse      = "from-response"
	getSomethingRoute = "GET /something"
	hostKey           = "host"
	latency           = "latency"
	remoteIP          = "remote_ip"
	requestID         = "request_id"
	sizeKey           = "size"
	something         = "/something"
	statusKey         = "status"
	userAgent         = "user_agent"
)

const healthPath = "/health"

var errBoom = errors.New("boom")

// requestLogger is the access log of a plain handler, as the relay proxy builds it.
func requestLogger(
	logger *slog.Logger, debug bool, opts ...requestlog.AccessLogOption,
) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		access := accesslog.Handler(
			accesslog.WithLogger(logger),
			accesslog.WithRecordFunc(requestlog.AccessLog(opts...)),
			accesslog.WithRequestSkip(requestlog.Skip(debug, func(p string) bool { return p == healthPath })),
		)

		return logging.Handler(access(next), logging.WithLogger(logger))
	}
}

// assertAccessLogged serves one request to a handler that answers with the status and checks the single access
// log line it produced, for an observer that keeps entries from the given level.
func assertAccessLogged(t *testing.T, level slog.Level, status int) {
	t.Helper()

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, something, nil)
	h := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(status) })

	logger, logs := slogutil.NewObserver(level)
	requestLogger(logger, false)(h).ServeHTTP(httptest.NewRecorder(), req)

	logFields := logs.All()[0].ContextMap()
	assert.Equal(t, 1, logs.Len())
	assert.Equal(t, int64(status), logFields[statusKey])
	assert.NotNil(t, logFields[latency])
	assert.Equal(t, getSomethingRoute, logFields[fixtures.LogKeyRequest])
	assert.NotNil(t, logFields[hostKey])
	assert.NotNil(t, logFields[sizeKey])
}

func TestRequestLogger200(t *testing.T) {
	t.Parallel()

	assertAccessLogged(t, slog.LevelDebug, http.StatusOK)
}

func TestRequestLogger300(t *testing.T) {
	t.Parallel()

	assertAccessLogged(t, slog.LevelDebug, http.StatusFound)
}

func TestRequestLogger400(t *testing.T) {
	t.Parallel()

	assertAccessLogged(t, slog.LevelDebug, http.StatusBadRequest)
}

func TestRequestLogger500(t *testing.T) {
	t.Parallel()

	assertAccessLogged(t, slog.LevelError, http.StatusInternalServerError)
}

func TestRequestLoggerHealth(t *testing.T) {
	t.Parallel()

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/health", nil)
	handler := http.HandlerFunc(
		func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusInternalServerError) },
	)

	obs, logs := slogutil.NewObserver(slog.LevelDebug)
	logger := obs
	requestLogger(logger, false)(handler).ServeHTTP(httptest.NewRecorder(), req)
	assert.Empty(t, logs.All())
}

func TestRequestLoggerHealthDebug(t *testing.T) {
	t.Parallel()

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/health", nil)
	handler := http.HandlerFunc(
		func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusInternalServerError) },
	)

	obs, logs := slogutil.NewObserver(slog.LevelDebug)
	logger := obs
	requestLogger(logger, true)(handler).ServeHTTP(httptest.NewRecorder(), req)
	assert.Len(t, logs.All(), 1)
}

func TestRequestLoggerRedactsAPIKey(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		uri  string
		want string
	}{
		{
			name: "no query",
			uri:  "/ws/v1/flag/change",
			want: "GET /ws/v1/flag/change",
		},
		{
			name: "apiKey only",
			uri:  "/stream/v1/sse/flag/change?apiKey=secret",
			want: "GET /stream/v1/sse/flag/change?apiKey=REDACTED",
		},
		{
			name: "apiKey among other params",
			uri:  "/stream/v1/ws/flag/change?a=1&apiKey=secret&b=2",
			want: "GET /stream/v1/ws/flag/change?a=1&apiKey=REDACTED&b=2",
		},
		{
			name: "no apiKey",
			uri:  "/stream/v1/ws/flag/change?a=1&b=2",
			want: "GET /stream/v1/ws/flag/change?a=1&b=2",
		},
		{
			name: "percent-encoded apiKey name",
			uri:  "/ws/v1/flag/change?api%4Bey=secret",
			want: "GET /ws/v1/flag/change?api%4Bey=REDACTED",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, tt.uri, nil)
			h := http.HandlerFunc(
				func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusUnauthorized) },
			)

			obs, logs := slogutil.NewObserver(slog.LevelDebug)
			requestLogger(obs, false)(h).ServeHTTP(httptest.NewRecorder(), req)
			assert.Equal(t, 1, logs.Len())
			assert.Equal(t, tt.want, logs.All()[0].ContextMap()[fixtures.LogKeyRequest])
		})
	}
}

func TestLog(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantContext map[string]any
		name        string
		wantMessage string
		span        trace.SpanContext
		rec         requestlog.Record
		wantLevel   slog.Level
	}{
		{
			name: "server error",
			rec: requestlog.Record{
				Status: http.StatusBadGateway, Method: http.MethodPost, URI: "/v1/eval", Err: errBoom,
				RemoteIP: "10.0.0.1", Host: "relay", UserAgent: "curl", RequestID: "id-1", Size: 7,
				Latency: 1500 * time.Microsecond,
			},
			wantLevel: slog.LevelError, wantMessage: serverErrorMessage,
			wantContext: map[string]any{
				"error": "boom", remoteIP: "10.0.0.1", latency: "1.5ms", hostKey: "relay",
				fixtures.LogKeyRequest: "POST /v1/eval", statusKey: int64(502), sizeKey: int64(7), userAgent: "curl",
				requestID: "id-1",
			},
		},
		{
			name: "client error redacts the apiKey",
			rec: requestlog.Record{
				Status: http.StatusBadRequest,
				Method: http.MethodGet,
				URI:    "/ws/v1/flag/change?apiKey=" + testsecret.Decode("czNjcjN0") + "&a=b",
			},
			wantLevel: slog.LevelWarn, wantMessage: clientError,
			wantContext: map[string]any{
				remoteIP:               "",
				latency:                "0s",
				hostKey:                "",
				fixtures.LogKeyRequest: "GET /ws/v1/flag/change?apiKey=REDACTED&a=b",
				statusKey:              int64(400),
				sizeKey:                int64(0),
				userAgent:              "",
				requestID:              "",
			},
		},
		{
			name: "a refused key is logged at the debug level, the apiKey redacted",
			rec: requestlog.Record{
				Status: http.StatusUnauthorized,
				Method: http.MethodGet,
				URI:    "/ws/v1/flag/change?apiKey=" + testsecret.Decode("czNjcjN0") + "&a=b",
			},
			wantLevel: slog.LevelDebug, wantMessage: clientError,
			wantContext: map[string]any{
				remoteIP:               "",
				latency:                "0s",
				hostKey:                "",
				fixtures.LogKeyRequest: "GET /ws/v1/flag/change?apiKey=REDACTED&a=b",
				statusKey:              int64(401),
				sizeKey:                int64(0),
				userAgent:              "",
				requestID:              "",
			},
		},
		{
			name:      "redirection",
			rec:       requestlog.Record{Status: http.StatusFound, Method: http.MethodGet, URI: "/"},
			wantLevel: slog.LevelDebug, wantMessage: "Redirection",
			wantContext: map[string]any{
				remoteIP: "", latency: "0s", hostKey: "", fixtures.LogKeyRequest: "GET /", statusKey: int64(302),
				sizeKey: int64(0), userAgent: "", requestID: "",
			},
		},
		{
			name:      "success",
			rec:       requestlog.Record{Status: http.StatusOK, Method: http.MethodGet, URI: "/?x"},
			wantLevel: slog.LevelDebug, wantMessage: fixtures.LogMessageSuccess,
			wantContext: map[string]any{
				remoteIP: "", latency: "0s", hostKey: "", fixtures.LogKeyRequest: "GET /?x", statusKey: int64(200),
				sizeKey: int64(0), userAgent: "", requestID: "",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			obs, logs := slogutil.NewObserver(slog.LevelDebug)
			ctx := trace.ContextWithSpanContext(t.Context(), tt.span)
			requestlog.Log(logctx.With(ctx, obs), &tt.rec)

			got := logs.All()
			require.Len(t, got, 1)
			assert.Equal(t, tt.wantLevel, got[0].Level)
			assert.Equal(t, tt.wantMessage, got[0].Message)
			assert.Equal(t, tt.wantContext, got[0].ContextMap())
		})
	}
}

// A line of a request logged with the context of its span has the trace and span IDs exactly once, whether the logger
// of the request has them already (the library puts them there) or the handler adds them from the context.
func TestLog_TraceIDs(t *testing.T) {
	t.Parallel()

	tracedSpan := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: trace.TraceID{
			0x4b,
			0xf9,
			0x2f,
			0x35,
			0x77,
			0xb3,
			0x4d,
			0xa6,
			0xa3,
			0xce,
			0x92,
			0x9d,
			0x0e,
			0x0e,
			0x47,
			0x36,
		},
		SpanID:     trace.SpanID{0x00, 0xf0, 0x67, 0xaa, 0x0e, 0x0e, 0x0e, 0x0e},
		TraceFlags: trace.FlagsSampled,
	})

	tests := []struct {
		name       string
		withLogger bool
	}{
		{name: "added by the handler from the context"},
		{name: "already on the logger of the request", withLogger: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var out bytes.Buffer

			service, err := slogkit.New("json", "debug", slogkit.WithWriter(&out))
			require.NoError(t, err)

			logger := service.Slog
			if tt.withLogger {
				logger = logger.With(slog.String("trace_id", tracedSpan.TraceID().String()),
					slog.String("span_id", tracedSpan.SpanID().String()))
			}

			ctx := trace.ContextWithSpanContext(t.Context(), tracedSpan)
			requestlog.Log(
				logctx.With(ctx, logger),
				&requestlog.Record{Status: http.StatusOK, Method: http.MethodGet, URI: "/"},
			)

			line := out.String()
			assert.Equal(t, 1, strings.Count(line, `"trace_id":"4bf92f3577b34da6a3ce929d0e0e4736"`), line)
			assert.Equal(t, 1, strings.Count(line, `"span_id":"00f067aa0e0e0e0e"`), line)
			assert.Equal(t, 1, strings.Count(line, "trace_id"), line)
		})
	}
}

// TestAccessLog checks that the record function writes a line only when the level of the status is enabled, and that
// the line is the same as ever when it is.
func TestAccessLog(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		level     slog.Level
		status    int
		wantLines int
	}{
		{name: "a success below the level", level: slog.LevelInfo, status: http.StatusOK, wantLines: 0},
		{name: "a success at the level", level: slog.LevelDebug, status: http.StatusOK, wantLines: 1},
		{name: "a refused key is debug", level: slog.LevelWarn, status: http.StatusUnauthorized, wantLines: 0},
		{name: "a refused key at debug", level: slog.LevelDebug, status: http.StatusUnauthorized, wantLines: 1},
		{name: "a cancelled client is not a warning", level: slog.LevelWarn, status: requestlog.StatusClientClosed},
		{
			name: "a cancelled client at debug", level: slog.LevelDebug, status: requestlog.StatusClientClosed,
			wantLines: 1,
		},
		{name: "a client error is a warning", level: slog.LevelWarn, status: http.StatusNotFound, wantLines: 1},
		{name: "a client error below error", level: slog.LevelError, status: http.StatusNotFound, wantLines: 0},
		{name: "a server error", level: slog.LevelError, status: http.StatusInternalServerError, wantLines: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			obs, logs := slogutil.NewObserver(tt.level)
			handler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(tt.status) })

			requestLogger(obs, true)(handler).ServeHTTP(
				httptest.NewRecorder(),
				httptest.NewRequestWithContext(t.Context(), http.MethodGet, something, http.NoBody),
			)

			require.Equal(t, tt.wantLines, logs.Len())

			if tt.wantLines == 1 {
				assert.Equal(t, int64(tt.status), logs.All()[0].ContextMap()[statusKey])
				assert.Equal(t, getSomethingRoute, logs.All()[0].ContextMap()[fixtures.LogKeyRequest])
			}
		})
	}
}

func TestRequestLoggerRequestID(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		requestHeader  string
		responseHeader string
		wantRequestID  string
	}{
		{name: "from the request", requestHeader: fromRequest, wantRequestID: fromRequest},
		{name: "from the response", responseHeader: fromResponse, wantRequestID: fromResponse},
		{name: "the request wins", requestHeader: fromRequest, responseHeader: fromResponse,
			wantRequestID: fromRequest},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, something, nil)
			if tt.requestHeader != "" {
				req.Header.Set("X-Request-ID", tt.requestHeader)
			}

			obs, logs := slogutil.NewObserver(slog.LevelDebug)
			handler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				if tt.responseHeader != "" {
					w.Header().Set("X-Request-ID", tt.responseHeader)
				}

				w.WriteHeader(http.StatusOK)
			})

			requestLogger(obs, false)(handler).ServeHTTP(httptest.NewRecorder(), req)

			require.Equal(t, 1, logs.Len())
			assert.Equal(t, tt.wantRequestID, logs.All()[0].ContextMap()[requestID])
		})
	}
}

// TestRequestLoggerReturnedErrors drives requests through the logger to handlers that fail or panic. The record
// carries the status that was sent to the client, at the level of its class (issue 63): a handler that returned
// an error is logged with its error status, and a recovered panic is a 500 whose error is in the record.
func TestRequestLoggerReturnedErrors(t *testing.T) {
	t.Parallel()

	tests := []struct {
		handler     func(http.ResponseWriter, *http.Request)
		name        string
		wantMessage string
		wantLevel   slog.Level
		wantStatus  int
		wantErr     bool
	}{
		{
			name:        "not found",
			handler:     func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNotFound) },
			wantStatus:  http.StatusNotFound,
			wantLevel:   slog.LevelWarn,
			wantMessage: clientError,
		},
		{
			name:        "forbidden stays a warning",
			handler:     func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusForbidden) },
			wantStatus:  http.StatusForbidden,
			wantLevel:   slog.LevelWarn,
			wantMessage: clientError,
		},
		{name: "unauthorized", handler: func(w http.ResponseWriter, r *http.Request) {
			requestlog.RecordError(r.Context(), errBoom)
			w.WriteHeader(http.StatusUnauthorized)
		}, wantStatus: http.StatusUnauthorized, wantLevel: slog.LevelDebug, wantMessage: clientError, wantErr: true},
		{name: "server error", handler: func(w http.ResponseWriter, r *http.Request) {
			requestlog.RecordError(r.Context(), errBoom)
			w.WriteHeader(http.StatusInternalServerError)
		},
			wantStatus: http.StatusInternalServerError, wantLevel: slog.LevelError,
			wantMessage: serverErrorMessage, wantErr: true},
		{
			// the client went away after the status was sent: the request is a 200 that ended early, not a server error
			name: "write failed after the header",
			handler: func(w http.ResponseWriter, r *http.Request) {
				helper.Handle(func(w http.ResponseWriter, _ *http.Request) error {
					w.WriteHeader(http.StatusOK)

					return helper.ResponseSent(errBoom)
				}, false).ServeHTTP(w, r)
			},
			wantStatus: http.StatusOK, wantLevel: slog.LevelDebug, wantMessage: fixtures.LogMessageSuccess,
			wantErr: true,
		},
		{
			name: "no status is a 200",
			//nolint:errcheck // best-effort write in test handler or fake
			handler:     func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("x")) },
			wantStatus:  http.StatusOK,
			wantLevel:   slog.LevelDebug,
			wantMessage: fixtures.LogMessageSuccess,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			obs, logs := slogutil.NewObserver(slog.LevelDebug)
			h := requestLogger(obs, false)(http.HandlerFunc(tt.handler))
			rec := httptest.NewRecorder()

			h.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/x", nil))

			assert.Equal(t, tt.wantStatus, rec.Code)

			got := logs.All()
			require.Len(t, got, 1)
			assert.Equal(t, tt.wantLevel, got[0].Level)
			assert.Equal(t, tt.wantMessage, got[0].Message)
			assert.Equal(t, int64(tt.wantStatus), got[0].ContextMap()[statusKey])

			if tt.wantErr {
				assert.Contains(t, got[0].ContextMap()["error"], errBoom.Error())
			}
		})
	}
}

func TestSkip(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		path  string
		query string
		debug bool
		want  bool
	}{
		{name: "health is skipped", path: healthPath, want: true},
		{name: "an evaluation is logged", path: "/v1/allflags"},
		{name: "debug logs everything", path: healthPath, debug: true},
		{
			name: "the query is not part of the decision", path: healthPath,
			query: strings.Repeat("q", 64<<10), want: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
			req.URL.Path, req.URL.RawQuery = tt.path, tt.query

			assert.Equal(t, tt.want, requestlog.Skip(tt.debug, func(p string) bool { return p == healthPath })(req))
		})
	}
}

// TestRequestLogger_FromContext checks that code below the middleware pulls the request logger with
// requestlog.From, that a port called on the stack of the request (here an exporter) gets that same logger, and that
// neither carries a background attribute.
func TestRequestLogger_FromContext(t *testing.T) {
	t.Parallel()

	service, logs := slogutil.NewObserver(slog.LevelDebug)
	sink := &mock.Exporter{}

	var fromContext, fromMiddleware *slog.Logger

	handler := logging.Handler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fromContext = requestlog.From(r.Context())
		fromMiddleware = logging.FromContext(r.Context())

		// the export runs on the stack of the request, with the logger the relay hands it as the data exporter does
		assert.NoError(t, sink.Export(logctx.With(r.Context(), requestlog.From(r.Context())), nil))
		requestlog.From(r.Context()).InfoContext(r.Context(), "in the flow")
		w.WriteHeader(http.StatusOK)
	}), logging.WithLogger(service))

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, something, nil)
	req.Header.Set("X-Request-ID", fromRequest)
	handler.ServeHTTP(httptest.NewRecorder(), req)

	assert.Same(t, fromMiddleware, fromContext, "the request logger itself, not a copy")

	received := sink.GetReceivedLoggers()
	require.Len(t, received, 1)
	assert.Same(t, fromMiddleware, received[0], "the exporter called by the request gets the request logger")

	records := logs.FilterMessage("in the flow").All()
	require.Len(t, records, 1)
	assert.Equal(t, fromRequest, records[0].ContextMap()[requestID])
	assert.NotContains(t, records[0].ContextMap(), "component")
}

// TestFrom checks the sources of the logger of a request, in order: the one the context carries, the request logger
// of the logging middleware, the default.
func TestFrom(t *testing.T) {
	t.Parallel()

	explicit := slog.New(slog.DiscardHandler)
	service := slog.New(slog.DiscardHandler)

	tests := []struct {
		build func(t *testing.T) context.Context
		want  func(t *testing.T, ctx context.Context) *slog.Logger
		name  string
	}{
		{
			name: "the logger of the context wins over the request logger",
			build: func(*testing.T) context.Context {
				return logctx.With(logging.NewContext(context.Background(), service), explicit)
			},
			want: func(*testing.T, context.Context) *slog.Logger { return explicit },
		},
		{
			name:  "the request logger is the fallback",
			build: func(*testing.T) context.Context { return logging.NewContext(context.Background(), service) },
			want:  func(*testing.T, context.Context) *slog.Logger { return service },
		},
		{
			name:  "no logger gives the default",
			build: func(*testing.T) context.Context { return context.Background() },
			want:  func(*testing.T, context.Context) *slog.Logger { return slog.Default() },
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := tt.build(t)
			assert.Same(t, tt.want(t, ctx), requestlog.From(ctx))
		})
	}
}

// TestRequestLogger_OnePerRequestUnderConcurrency checks that goroutines of one request (segment prefetch, bulk
// helpers) that ask for its logger together get the same one, built once, and that the next request gets its own.
func TestRequestLogger_OnePerRequestUnderConcurrency(t *testing.T) {
	t.Parallel()

	const askers = 32

	service, _ := slogutil.NewObserver(slog.LevelDebug)

	var seen [2][askers]*slog.Logger

	for round := range seen {
		handler := logging.Handler(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			var wg sync.WaitGroup

			ctx := r.Context()

			for i := range askers {
				wg.Go(func() { seen[round][i] = requestlog.From(ctx) })
			}

			wg.Wait()
		}), logging.WithLogger(service))

		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, something, nil)
		handler.ServeHTTP(httptest.NewRecorder(), req)
	}

	for round := range seen {
		for _, logger := range seen[round] {
			assert.Same(t, seen[round][0], logger)
		}
	}

	assert.NotSame(t, seen[0][0], seen[1][0], "a request has a logger of its own")
}

// A line of a level that the logger does not write is not built: the success of a request is a debug line.
func TestLog_LevelDisabled(t *testing.T) {
	t.Parallel()

	var out bytes.Buffer

	service, err := slogkit.New("json", "info", slogkit.WithWriter(&out))
	require.NoError(t, err)

	requestlog.Log(
		logctx.With(t.Context(), service.Slog),
		&requestlog.Record{Status: http.StatusOK, Method: http.MethodGet, URI: "/"},
	)
	assert.Empty(t, out.String())

	requestlog.Log(
		logctx.With(t.Context(), service.Slog),
		&requestlog.Record{Status: http.StatusBadGateway, Method: http.MethodGet, URI: "/"},
	)
	assert.Contains(t, out.String(), "Server error")
}
