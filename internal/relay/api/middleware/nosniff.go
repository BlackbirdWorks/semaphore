package middleware

import (
	"net/http"

	"github.com/blackbirdworks/semaphore/pkgs/protocol"
)

// NoSniff is a middleware that sets X-Content-Type-Options: nosniff on every response, so that a browser trusts the
// declared media type of each answer: the JSON of a handler, of the huma error writer, of the refusals, of the
// router (404 and 405) and of a recovered panic, whichever code wrote it. A response that is not JSON (the stream of
// changes, a metrics page) is not affected, and an upgrade to a websocket (101) carries the header like any other
// answer, which does not change its meaning.
func NoSniff() Func {
	// one slice of one element, the same for every response: no allocation (see [VersionHeader]).
	value := []string{protocol.NoSniff}[:1:1]
	// the canonical form of the name, found once
	name := http.CanonicalHeaderKey(protocol.HeaderContentTypeOptions)

	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header()[name] = value

			next.ServeHTTP(w, r)
		})
	}
}
