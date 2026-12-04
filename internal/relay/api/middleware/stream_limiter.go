package middleware

import (
	"context"
	"net/http"

	"github.com/blackbirdworks/semaphore/internal/relay/helper"
	"github.com/blackbirdworks/semaphore/internal/relay/service/stream"
)

// The bodies of the refusals of a stream, constants like the ones of the key refusals: nothing is built for them.
const (
	// refusedStreamCap is the refusal of a stream when the replica has as many streams as its cap.
	refusedStreamCap = `{"message":"Too many open streams, retry later"}` + "\n"
	// refusedStreamDraining is the refusal of a stream when the replica is shutting down.
	refusedStreamDraining = `{"message":"Shutting down, retry later"}` + "\n"
)

// retryAfterHeader is the canonical name of the header that tells a client when to come back.
const retryAfterHeader = "Retry-After"

// StreamLimiter caps the open streams of the replica. Put it after the authorizer: a request with a key that is not
// accepted is refused (401) before it asks for a slot. A stream over the cap, or on a replica that is shutting down,
// gets 503 and a Retry-After within the reconnect window, before the handler allocates anything: the refusal takes no
// lock and builds no body. A browser EventSource does not retry a status other than 200 by itself, a provider backs
// off by its own rule; a client that reads Retry-After uses it. The slot is given back when the handler returns, on
// every path (the client left, the server stopped, a write failed, the handler panicked). A nil limiter lets
// everything through.
func StreamLimiter(limiter *stream.Limiter, transport stream.Transport) Func {
	return func(next http.Handler) http.Handler {
		if limiter == nil {
			return next
		}

		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			slot, reason, ok := limiter.Acquire(r.Context(), transport)
			if !ok {
				refuseStream(w, r, limiter, reason)

				return
			}

			defer slot.Release()

			ctx, cancel := context.WithCancel(r.Context())
			defer cancel()

			// the drain of the shutdown ends the stream through its context
			slot.Bind(cancel)

			next.ServeHTTP(w, r.WithContext(ctx))
		})
	}
}

func refuseStream(w http.ResponseWriter, r *http.Request, limiter *stream.Limiter, reason stream.Reason) {
	header := w.Header()
	header[retryAfterHeader] = limiter.RetryAfter()
	header.Set("Cache-Control", "no-store")

	body := refusedStreamCap
	if reason == stream.ReasonDraining {
		body = refusedStreamDraining
	}

	helper.WriteRefusal(w, r, http.StatusServiceUnavailable, body)
}
