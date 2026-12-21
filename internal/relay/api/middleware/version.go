package middleware

import (
	"net/http"
)

const (
	// VersionHeaderName is the response header carrying the version of the relay proxy.
	VersionHeaderName = "X-Semaphore-Version"
	// LegacyVersionHeaderName is the name GO Feature Flag used for the same header, still sent
	// next to VersionHeaderName for the clients that read it.
	LegacyVersionHeaderName = "X-Gofeatureflag-Version"
)

// VersionHeader is a middleware that adds the version of the relay proxy in the headers
// VersionHeaderName and LegacyVersionHeaderName, unless disabled is true.
func VersionHeader(version string, disabled bool) Func {
	// the value is one slice of one element that the middleware owns, the same for every response: setting the
	// header is two map writes, no allocation. The slice has no spare room, so Add on the header copies it, and
	// Set and Del replace it, so no code that uses the header can change the value of another response.
	value := []string{version}[:1:1]

	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if !disabled {
				h := w.Header()
				h[VersionHeaderName] = value
				h[LegacyVersionHeaderName] = value
			}

			next.ServeHTTP(w, r)
		})
	}
}
