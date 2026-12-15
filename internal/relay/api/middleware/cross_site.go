package middleware

import (
	"net/http"

	"github.com/blackbirdworks/semaphore/internal/relay/helper"
)

const (
	// headerSecFetchSite is the fetch metadata header that a browser sends on every request, and a page cannot set
	// or change.
	headerSecFetchSite = "Sec-Fetch-Site"
	// crossSite is its value for a request that a page of another site made.
	crossSite = "cross-site"

	refusedCrossSite = `{"message":"Cross-site requests are refused"}` + "\n"
)

// RefuseCrossSite is a middleware that answers 403 to every request that a browser marks as made by a page of another
// site (Sec-Fetch-Site: cross-site), whatever its method. It is for the ops listener: a page on any website can make
// the browser of a visitor send a request to a relay that the visitor can reach, and although CORS is off there (the
// page reads no answer), the request still runs, so a GET to /debug/pprof/profile?seconds=30 burns CPU. Requests
// without the header (curl, Prometheus, the probes of a platform, the CLI) and the values same-origin (the Swagger
// UI), same-site and none (an address typed in the browser) pass. [http.CrossOriginProtection] is not used: it
// checks the unsafe methods only and it refuses same-site ones too.
func RefuseCrossSite() Func {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get(headerSecFetchSite) == crossSite {
				helper.WriteRefusal(w, r, http.StatusForbidden, refusedCrossSite)

				return
			}

			next.ServeHTTP(w, r)
		})
	}
}
