package middleware

import (
	"net/http"
	"strings"

	"github.com/blackbirdworks/semaphore/internal/relay/helper"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
)

const (
	varyHeader         = "Vary"
	cacheControlHeader = "Cache-Control"
	// apiKeyQuery is the query parameter that carries the key of a stream, for a client that cannot set a header.
	apiKeyQuery = "apiKey"
)

// ProtectedResponses marks the answers of the routes that a key protects, so that no cache or proxy that is shared
// serves the answer to one caller to another. Every answer of such a route (the success, the 304, the refusals and
// the errors) carries Vary with the headers that carry the credential, because the answer depends on them: a cache
// that keeps one answer for a request without a key must not serve it to a request with one, and the other way round.
// An answer to a request that carries a credential, or every answer when keys are required, also carries
// "Cache-Control: private, no-store". The ETag and If-None-Match behaviour of the routes is not touched.
//
// An answer to a request without a credential, when the relay requires no key (the flag set that is published to
// everybody, or no keys at all), is a public answer: it keeps no Cache-Control and stays cacheable.
//
// Vary lists the credential headers, then the names in alsoVaries, and nothing else: the relay compresses no answer (no
// Accept-Encoding), and its CORS grant is the same for every origin, but the CORS layer of the main listener adds
// Origin to every answer. The main listener names it here, so that the layer finds it in the header and adds nothing
// (it would otherwise join the two values into a new string, one allocation on every request).
//
// required reports whether the keys are required now; applies selects the requests the middleware is for (nil: all).
// The values are built once: the middleware sets the headers without an allocation.
func ProtectedResponses(required func() bool, applies func(*http.Request) bool, alsoVaries ...string) Func {
	// each value is one slice of one element that the middleware owns, the same for every response; the slice has no
	// spare room, so Add on the header copies it, and Set and Del replace it.
	vary := []string{strings.Join(append([]string{protocol.HeaderAuthorization, "X-API-Key"}, alsoVaries...), ", ")}[:1:1]
	private := []string{"private, no-store"}[:1:1]

	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if applies == nil || applies(r) {
				header := w.Header()

				if len(header[varyHeader]) == 0 {
					header[varyHeader] = vary
				} else {
					header.Add(varyHeader, vary[0])
				}

				if required() || carriesCredential(r) {
					header[cacheControlHeader] = private
				}
			}

			next.ServeHTTP(w, r)
		})
	}
}

// carriesCredential reports whether the request holds a key or a token, in a header or in the query of a stream.
func carriesCredential(r *http.Request) bool {
	return len(r.Header[helper.XAPIKeyHeader]) > 0 || len(r.Header[protocol.HeaderAuthorization]) > 0 ||
		queryCarriesKey(r.URL.RawQuery)
}

// queryCarriesKey reports whether the query holds a key as the authentication of a stream reads it (the same parser:
// an encoded name or value is decoded, the first of two parameters counts, an empty value is no key). A request with
// no query, the common case, costs nothing.
func queryCarriesKey(rawQuery string) bool {
	return rawQuery != "" && helper.QueryValue(rawQuery, apiKeyQuery) != ""
}
