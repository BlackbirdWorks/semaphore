package api

import (
	"context"
	"log/slog"
	"net/http"
	"strings"

	"github.com/blackbirdworks/semaphore/internal/relay/requestlog"
)

// bodyDumpSkipper returns the skipper of the body dump middleware.
// The dump is skipped for swagger, the health and probe endpoints, when the debug level is disabled, and for the
// flag file validation endpoint to avoid buffering and logging the flag files sent to it.
func bodyDumpSkipper(logger *slog.Logger) func(r *http.Request) bool {
	return func(r *http.Request) bool {
		path := r.URL.Path

		// the level first: it is a field read, and with the default level no request needs the path checks
		return !logger.Enabled(context.Background(), slog.LevelDebug) ||
			strings.HasPrefix(path, "/swagger") ||
			path == "/admin/v1/flags/validate" ||
			IsHealthPath(path)
	}
}

// bodyDumpHandler logs request bodies with truncation for large payloads.
// Bodies larger than maxBodyLogSize are truncated and suffixed with a marker.
func bodyDumpHandler() func(r *http.Request, body []byte) {
	const (
		maxBodyLogSize      = 8192 // 8KiB
		truncatedBodySuffix = "... truncated ..."
	)

	return func(r *http.Request, reqBody []byte) {
		ctx := r.Context()

		logger := requestlog.From(ctx)
		if len(reqBody) <= maxBodyLogSize {
			logger.LogAttrs(
				ctx,
				slog.LevelDebug,
				"Request info",
				slog.String("request_body", string(reqBody)),
			)

			return
		}

		// body is too large, truncate the request body and log it: the text is made for this one line, so no request
		// content is kept in a buffer that outlives it
		logger.LogAttrs(
			ctx,
			slog.LevelDebug,
			"Request info",
			slog.String("request_body", string(reqBody[:maxBodyLogSize])+truncatedBodySuffix),
		)
	}
}
