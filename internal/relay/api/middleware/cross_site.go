package middleware

import (
	"net/http"
	"strings"

	"github.com/blackbirdworks/semaphore/internal/relay/helper"
)

const (
	// headerSecFetchSite is the fetch metadata header that a browser sends on every request, and a page cannot set
	// or change.
	headerSecFetchSite = "Sec-Fetch-Site"
	// crossSite is its value for a request that a page of another site made.
	crossSite = "cross-site"

	refusedCrossSite = `{"message":"Cross-site requests are refused: open this address directly in the browser ` +
		`(not from a link of another site) or call it with curl"}` + "\n"
)

// RefuseCrossSite is a middleware that answers 403 to every request that a browser marks as made by a page of another
// site (Sec-Fetch-Site: cross-site), whatever its method. It is for the ops listener: a page on any website can make
// the browser of a visitor send a request to a relay that the visitor can reach, and although CORS is off there (the
// page reads no answer), the request still runs, so a GET to /debug/pprof/profile?seconds=30 burns CPU. Requests
// without the header (curl, Prometheus, the probes of a platform, the CLI) and the values same-origin (the Swagger
// UI), same-site and none (an address typed in the browser) pass. A link of another site to this listener is a
// cross-site navigation and is refused too: a page can open the profiler in a popup as well as fetch it. Any header
// line or comma separated item that reads cross-site (case and spaces ignored) refuses; an unknown value passes.
// [http.CrossOriginProtection] is not used: it checks the unsafe methods only and it refuses same-site ones too.
//
// Limit: browsers send fetch metadata to https URLs and to localhost only, not to a plain http address of a network,
// so on a cleartext ops listener that is not on localhost this middleware sees no header and does nothing. Serve the
// listener over TLS, keep it on loopback or close it with a network policy.
func RefuseCrossSite() Func {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if isCrossSite(r.Header.Values(headerSecFetchSite)) {
				helper.WriteRefusal(w, r, http.StatusForbidden, refusedCrossSite)

				return
			}

			next.ServeHTTP(w, r)
		})
	}
}

func isCrossSite(lines []string) bool {
	for _, line := range lines {
		for item := range strings.SplitSeq(line, ",") {
			if strings.EqualFold(strings.TrimSpace(item), crossSite) {
				return true
			}
		}
	}

	return false
}
