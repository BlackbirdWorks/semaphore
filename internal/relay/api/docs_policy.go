package api

import (
	"fmt"
	"net/http"
	"net/url"
	"strings"
)

const (
	// docsPagePattern is the route of the Swagger UI page.
	docsPagePattern = "GET /swagger/index.html"
	headerCSP       = "Content-Security-Policy"
	connectSelf     = "connect-src 'self';"
)

type policyWriter struct {
	http.ResponseWriter

	connect string
}

// originOf is the origin (scheme://host[:port]) of an absolute URL, empty for no URL.
func originOf(raw string) string {
	parsed, err := url.Parse(raw)
	if err != nil || parsed.Scheme == "" || parsed.Host == "" {
		return ""
	}

	return parsed.Scheme + "://" + parsed.Host
}

// connectAlso lets the page of next send requests to origin, the public URL of the main listener, next to its own
// origin. huma sets a policy of its own that allows the latter only, so the header is changed when the page is written.
func connectAlso(next http.Handler, origin string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		next.ServeHTTP(&policyWriter{ResponseWriter: w, connect: "connect-src 'self' " + origin + ";"}, r)
	})
}

// Write widens the policy, which is a no-op once done, and writes p.
func (w *policyWriter) Write(p []byte) (int, error) {
	header := w.Header()
	header.Set(headerCSP, strings.Replace(header.Get(headerCSP), connectSelf, w.connect, 1))

	n, err := w.ResponseWriter.Write(p)
	if err != nil {
		return n, fmt.Errorf("writing the Swagger UI page: %w", err)
	}

	return n, nil
}

// Unwrap returns the writer of the server, for [http.ResponseController].
func (w *policyWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }
