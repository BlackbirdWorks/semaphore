package middleware

import (
	"context"
	"net/http"

	"github.com/blackbirdworks/semaphore/internal/relay/helper"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/internal/relay/service/stream"
)

// The bodies of the refusals of a stream, constants like the ones of the key refusals: nothing is built for them.
const (
	// refusedStreamCap is the refusal of a stream when the replica has as many streams as its cap.
	refusedStreamCap = `{"message":"Too many open streams, retry later"}` + "\n"
	// refusedStreamShare is the refusal of a stream when its caller (an API key, or the callers without a key) holds
	// its share of the streams already: other callers still get a stream.
	refusedStreamShare = `{"message":"Too many open streams for this caller, retry later"}` + "\n"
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
//
// When the relay has API keys (keys.AuthenticationEnabled), the stream counts against the share of its key, or against
// the share of the callers without a key; the authorizer ran before, so the key is one the relay accepts. Without API
// keys every caller is the same and only the cap of the replica applies.
func StreamLimiter(limiter *stream.Limiter, transport stream.Transport, keys service.APIKeys) Func {
	return func(next http.Handler) http.Handler {
		if limiter == nil {
			return next
		}

		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			slot, reason, ok := limiter.AcquireFor(r.Context(), transport, streamCaller(r, keys))
			if !ok {
				refuseStream(w, r, limiter, reason)

				return
			}

			defer slot.Release()

			ctx, cancel := context.WithCancel(r.Context())
			defer cancel()

			// the drain of the shutdown ends the stream through its context
			slot.Bind(cancel)

			next.ServeHTTP(w, r.WithContext(stream.WithSlot(ctx, slot)))
		})
	}
}

func refuseStream(w http.ResponseWriter, r *http.Request, limiter *stream.Limiter, reason stream.Reason) {
	header := w.Header()
	header[retryAfterHeader] = limiter.RetryAfter()
	header.Set("Cache-Control", "no-store")

	body := refusedStreamCap

	switch reason {
	case stream.ReasonDraining:
		body = refusedStreamDraining
	case stream.ReasonKeyCap, stream.ReasonAnonymousCap:
		body = refusedStreamShare
	case stream.ReasonCap:
	}

	helper.WriteRefusal(w, r, http.StatusServiceUnavailable, body)
}

// streamCaller is who asks for the stream: the key of the request, no key, or nobody in particular when the relay has
// no API keys (then any key a client sends is not checked and says nothing).
func streamCaller(r *http.Request, keys service.APIKeys) stream.Caller {
	if !keys.AuthenticationEnabled() {
		return stream.Caller{}
	}

	if key := helper.StreamAPIKey(r); key != "" {
		return stream.KeyedCaller(key)
	}

	return stream.AnonymousCaller()
}
