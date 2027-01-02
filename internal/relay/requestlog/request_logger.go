package requestlog

import (
	"context"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/blackbirdworks/huma-middleware/middleware/accesslog"
	"github.com/blackbirdworks/huma-middleware/middleware/logging"

	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/slogkit"
)

// errorKey is the name of the attribute that carries the error of the request.
const errorKey = "error"

// StatusClientClosed is the status of a request that its client cancelled (the convention of the proxies): the client
// is gone and reads nothing. The access log records it at the debug level, as it records a cancelled request that sent
// no answer at all: nobody failed.
const StatusClientClosed = 499

// StatusNone is the status of a request that ended by a panic before it sent anything (the access log reports 0): the
// client got no answer, so the line is a server error, not a success.
const StatusNone = 0

// fallbackRoute is the pattern of the route that answers every request no other route serves.
const fallbackRoute = "/"

// MaxFieldBytes is the longest value of a request that a log record carries. The caller of a request chooses the
// path, the query, the host and the user agent, and the server reads up to 1 MiB of them, so a record must not hold
// them whole: a caller without a key would write a line of that size per request.
const MaxFieldBytes = 2048

// Record is what the request logger logs about a request. It holds no framework type, so the logging is
// the same whatever the router that fills it.
type Record struct {
	Err       error
	RemoteIP  string
	Host      string
	Method    string
	URI       string
	UserAgent string
	RequestID string
	Latency   time.Duration
	Size      int64
	Status    int
	// Unmatched is true for a request that no route serves (the fallback route answers it): its client error is
	// logged at the debug level, like a refused key.
	Unmatched bool
	// Preflight is true for a CORS preflight (an OPTIONS request with the headers Origin and
	// Access-Control-Request-Method): its refusal (403) is logged at the debug level, like a refused key.
	Preflight bool
}

// AccessLogOption changes what [AccessLog] writes.
type AccessLogOption func(*accessLogOptions)

type accessLogOptions struct {
	debugRefusedPreflights bool
}

// From returns the logger of the code that serves a request: the logger the context carries ([logctx.With], as the
// access log puts the one of its record), else the request logger of the logging middleware, which it builds the
// first time it is asked for and keeps for the whole request, else [slog.Default]. Code of the relay that runs in the
// flow of a request calls it where code outside the relay calls [logctx.From]: the library packages (the root
// package, the exporters, the retrievers) never know the HTTP middleware, and the relay hands them a logger with
// [logctx.With] before it calls them.
func From(ctx context.Context) *slog.Logger {
	if logger, ok := logctx.Lookup(ctx); ok {
		return logger
	}

	return logging.FromContext(ctx)
}

// Skip is the skipper of the access log: a request for which quiet says that its escaped path
// ([url.URL.EscapedPath]) is a monitoring endpoint is not logged, unless the debug level is on and everything is
// logged. The caller decides what a monitoring endpoint is, so that the access log, the router and the tracing agree.
func Skip(debug bool, quiet func(escapedPath string) bool) func(*http.Request) bool {
	return func(r *http.Request) bool { return !debug && quiet(r.URL.EscapedPath()) }
}

// RecordError keeps err as the error of the request: the access log reports it.
func RecordError(ctx context.Context, err error) {
	if err != nil {
		logging.AddAttrs(ctx, slog.Any(errorKey, err))
	}
}

// WithDebugRefusedPreflights logs a refused CORS preflight ([Record.Preflight]) at the debug level. It is for a
// listener with a CORS policy. Without it the refusal is a warning, as on the ops listener, where a 403 of a
// preflight is the refusal of a cross-site request.
func WithDebugRefusedPreflights() AccessLogOption {
	return func(o *accessLogOptions) { o.debugRefusedPreflights = true }
}

// AccessLog writes the access log record of a request, the one [Log] defines, from what the accesslog
// middleware of huma-middleware knows about it. It is the function given to accesslog.WithRecordFunc: the record is
// pooled, everything is copied during the call. The error of the request ([RecordError]) is not read from the
// record: the logger the function receives is the one of the request logger, which adds the attributes of the request
// (the error among them) to the line.
func AccessLog(opts ...AccessLogOption) func(ctx context.Context, logger *slog.Logger, r *accesslog.Record) {
	var options accessLogOptions
	for _, opt := range opts {
		opt(&options)
	}

	return func(ctx context.Context, logger *slog.Logger, r *accesslog.Record) {
		// the record is built (the address is split, the URI is made) only for a line that is written
		preflight := options.debugRefusedPreflights && refusedPreflight(r)
		if !logger.Enabled(ctx, requestLevel(r.Status, unmatched(r.Route), preflight)) {
			return
		}

		rec := Record{
			RemoteIP:  remoteIP(r.RemoteAddr),
			Latency:   r.Duration,
			Host:      r.Host,
			Method:    r.Method,
			URI:       r.RequestURI(),
			UserAgent: r.UserAgent,
			RequestID: r.RequestID,
			Status:    r.Status,
			Size:      r.Size,
			Unmatched: unmatched(r.Route),
			Preflight: preflight,
		}
		Log(logctx.With(ctx, logger), &rec)
	}
}

// remoteIP returns the address of the peer of the connection, without its port.
func remoteIP(addr string) string {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return addr
	}

	return host
}

// refusedPreflight says if the request is a CORS preflight that was answered 403. The headers are read for such an
// answer only.
func refusedPreflight(r *accesslog.Record) bool {
	return r.Status == http.StatusForbidden && r.Method == http.MethodOptions &&
		r.Header("Origin") != "" && r.Header("Access-Control-Request-Method") != ""
}

// requestLevel is the level of the line of a request with that status.
func requestLevel(status int, unmatched, preflight bool) slog.Level {
	switch {
	case status >= http.StatusInternalServerError || status == StatusNone:
		return slog.LevelError
	case status == StatusClientClosed:
		return slog.LevelDebug
	case status == http.StatusUnauthorized:
		// a refused API key is logged at the debug level only: the keys are shipped in external clients, so a stream
		// of wrong keys is expected traffic, and a warning per refusal would let a client flood the log. The
		// requests metric counts them (code 401, by route).
		return slog.LevelDebug
	case preflight && status == http.StatusForbidden:
		// the CORS policy refuses a preflight before any key is checked: a warning per refusal would let a caller
		// without a key flood the log
		return slog.LevelDebug
	case unmatched && status == http.StatusNotFound:
		// a caller without a key picks the path of an unmatched request: a warning per unknown path would let it
		// flood the log. The requests metric counts them (url "unmatched"). A 404 of a real route (an unknown flag)
		// keeps its level.
		return slog.LevelDebug
	case status >= http.StatusBadRequest:
		return slog.LevelWarn
	default:
		return slog.LevelDebug
	}
}

// Log logs a request at the level of its status, with the logger of the request ([From]): server errors
// are errors, client errors warnings (a refused API key, 401, and a refused CORS preflight are debug), the rest is
// debug. Nothing is built when the level is disabled.
func Log(ctx context.Context, r *Record) {
	logger := From(ctx)
	level := requestLevel(r.Status, r.Unmatched, r.Preflight)

	if !logger.Enabled(ctx, level) {
		return
	}

	// the trace and span IDs of the request are added by the handler of the logger, from the context

	attrs := []slog.Attr{
		slogkit.Err(r.Err),
		slog.String("remote_ip", r.RemoteIP),
		slog.String("latency", r.Latency.String()),
		slog.String("host", Bound(r.Host)),
		slog.String("request", Bound(r.Method)+" "+Bound(redactAPIKey(r.URI))),
		slog.Int("status", r.Status),
		slog.Int64("size", r.Size),
		slog.String("user_agent", Bound(r.UserAgent)),
		slog.String("request_id", Bound(r.RequestID)),
	}

	switch n := r.Status; {
	case n >= http.StatusInternalServerError || n == StatusNone:
		logger.LogAttrs(ctx, level, "Server error", attrs...)
	case n >= http.StatusBadRequest:
		logger.LogAttrs(ctx, level, "Client error", attrs...)
	case n >= http.StatusMultipleChoices:
		logger.LogAttrs(ctx, level, "Redirection", attrs...)
	default:
		logger.LogAttrs(ctx, level, "Success", attrs...)
	}
}

// unmatched says if the route of a request, as the access log reports it, is the fallback route.
func unmatched(route string) bool { return route == fallbackRoute }

// redactAPIKey masks the apiKey query parameter value so it never reaches the logs.
// Stream endpoints receive the key as a query param, because browsers can't set websocket headers (#4330).
func redactAPIKey(uri string) string {
	path, query, found := strings.Cut(uri, "?")
	if !found {
		return uri
	}

	// a key that is named apiKey, or percent-encoded into it, has "apiKey" or a "%" in the query: any other query
	// is logged as it is, nothing is built.
	if !strings.Contains(query, "apiKey") && !strings.Contains(query, "%") {
		return uri
	}

	params := strings.Split(query, "&")
	for i, p := range params {
		key, _, _ := strings.Cut(p, "=")

		k, err := url.QueryUnescape(key)
		if err == nil && k == "apiKey" {
			params[i] = key + "=REDACTED"
		}
	}

	return path + "?" + strings.Join(params, "&")
}

// Bound returns the value as it is when it has at most [MaxFieldBytes] bytes (no allocation), else its first
// [MaxFieldBytes] bytes, cut at a character boundary so that the text stays valid UTF-8, followed by a marker that
// says the value was cut and how long it was.
func Bound(value string) string {
	if len(value) <= MaxFieldBytes {
		return value
	}

	end := MaxFieldBytes
	for end > 0 && !utf8.RuneStart(value[end]) {
		end--
	}

	return value[:end] + "...[cut: " + strconv.Itoa(len(value)) + " bytes]"
}
