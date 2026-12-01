// Package testclient gives tests an HTTP client with a transport of its own.
//
// A test must not send through [http.DefaultClient]: httptest.Server.Close closes the idle connections of
// [http.DefaultTransport], so a parallel test that closes its server breaks the request of another that shares the
// default transport ("http: CloseIdleConnections called").
package testclient

import (
	"net/http"
	"testing"
)

// New returns an HTTP client with its own transport, closed when the test ends.
func New(tb testing.TB) *http.Client {
	tb.Helper()

	transport := &http.Transport{}

	tb.Cleanup(transport.CloseIdleConnections)

	return &http.Client{Transport: transport}
}
