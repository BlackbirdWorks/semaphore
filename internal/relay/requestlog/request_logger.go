package requestlog

import (
	"context"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/blackbirdworks/huma-middleware/middleware/accesslog"
	"github.com/blackbirdworks/huma-middleware/middleware/logging"
	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/slogkit"
)

// skipURL is what we use as a default.
// Some endpoints are excluded from the logs to avoid flooding the logs and
// because they are not bringing a lot of value.
func skipURL(target *url.URL) bool {
	skipperURL := []string{"/health", "/info", "/metrics"}

	// the URL is skipped when its text is a prefix of one of the paths: a text longer than the longest of them is not,
	// and it is not built (a client chooses the length of its path and query, and a copy of it costs the same).
	longest := 0
	for _, ignoredPath := range skipperURL {
		longest = max(longest, len(ignoredPath))
	}

	if len(target.Path) > longest || len(target.RawQuery) > longest || len(target.Opaque) > longest ||
		len(target.Host) > longest {
		return false
	}

	text := target.String()
	for _, ignoredPath := range skipperURL {
		if strings.HasPrefix(ignoredPath, text) {
			return true
		}
	}

	return false
}

// Handler puts the logger of the request into the request context, for [logctx.From]: everything that runs in the flow
// of the request (handlers, evaluation, a port call on the stack of the request) pulls the request logger from its
// context and logs with the attributes of the request. It runs after the logging middleware, which builds that
// logger; the logger lives as long as the request context and is never copied into work that outlives the request.
func Handler(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		withLogger := r.WithContext(logctx.With(ctx, logging.FromContext(ctx)))

		// what the router and the form parser set on the request they receive goes back to the one this handler got,
		// as the logging middleware does for its own copy
		defer func() {
			if withLogger.MultipartForm != nil {
				r.MultipartForm = withLogger.MultipartForm
			}

			if withLogger.Pattern != "" {
				r.Pattern = withLogger.Pattern
			}
		}()

		next.ServeHTTP(w, withLogger)
	})
}

// Skip is the skipper of the access log: the monitoring endpoints are not logged, unless the debug level is on
// and everything is logged.
func Skip(debug bool) func(*http.Request) bool {
	return func(r *http.Request) bool { return !debug && skipURL(r.URL) }
}

// RecordError keeps err as the error of the request: the access log reports it.
func RecordError(ctx context.Context, err error) {
	if err != nil {
		logging.AddAttrs(ctx, slog.Any(errorKey, err))
	}
}

// errorKey is the name of the attribute that carries the error of the request.
const errorKey = "error"

// AccessLog writes the access log record of a request, the one [Log] defines, from what the accesslog
// middleware of huma-middleware knows about it. It is the function given to accesslog.WithRecordFunc: the record is
// pooled, everything is copied during the call. The error of the request ([RecordError]) is not read from the
// record: the logger the function receives is the one of the request logger, which adds the attributes of the request
// (the error among them) to the line.
func AccessLog() func(ctx context.Context, logger *slog.Logger, r *accesslog.Record) {
	return func(ctx context.Context, logger *slog.Logger, r *accesslog.Record) {
		// the record is built (the address is split, the URI is made) only for a line that is written
		if !logger.Enabled(ctx, requestLevel(r.Status)) {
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
}

// requestLevel is the level of the line of a request with that status.
func requestLevel(status int) slog.Level {
	switch {
	case status >= http.StatusInternalServerError:
		return slog.LevelError
	case status == http.StatusUnauthorized:
		// a refused API key is logged at the debug level only: the keys are shipped in external clients, so a stream
		// of wrong keys is expected traffic, and a warning per refusal would let a client flood the log. The
		// requests metric counts them (code 401, by route).
		return slog.LevelDebug
	case status >= http.StatusBadRequest:
		return slog.LevelWarn
	default:
		return slog.LevelDebug
	}
}

// Log logs a request at the level of its status, with the logger the context carries ([logctx.From]): server errors
// are errors, client errors warnings (a refused API key, 401, is debug), the rest is debug. Nothing is built when the
// level is disabled.
func Log(ctx context.Context, r *Record) {
	logger := logctx.From(ctx)
	level := requestLevel(r.Status)

	if !logger.Enabled(ctx, level) {
		return
	}

	// a record function replaces the record of the library, which adds the IDs of the span: do it here, once the level
	// is known to be enabled (formatting the IDs allocates).
	if sc := trace.SpanContextFromContext(ctx); sc.IsValid() {
		logger = logger.With(
			slog.String("trace_id", sc.TraceID().String()),
			slog.String("span_id", sc.SpanID().String()),
		)
	}

	attrs := []slog.Attr{
		slogkit.Err(r.Err),
		slog.String("remote_ip", r.RemoteIP),
		slog.String("latency", r.Latency.String()),
		slog.String("host", r.Host),
		slog.String("request", r.Method+" "+redactAPIKey(r.URI)),
		slog.Int("status", r.Status),
		slog.Int64("size", r.Size),
		slog.String("user_agent", r.UserAgent),
		slog.String("request_id", r.RequestID),
	}

	switch n := r.Status; {
	case n >= http.StatusInternalServerError:
		logger.LogAttrs(ctx, level, "Server error", attrs...)
	case n >= http.StatusBadRequest:
		logger.LogAttrs(ctx, level, "Client error", attrs...)
	case n >= http.StatusMultipleChoices:
		logger.LogAttrs(ctx, level, "Redirection", attrs...)
	default:
		logger.LogAttrs(ctx, level, "Success", attrs...)
	}
}

// redactAPIKey masks the apiKey query parameter value so it never reaches the logs.
// Stream endpoints receive the key as a query param, because browsers can't set websocket headers (#4330).
func redactAPIKey(uri string) string {
	path, query, found := strings.Cut(uri, "?")
	if !found {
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
