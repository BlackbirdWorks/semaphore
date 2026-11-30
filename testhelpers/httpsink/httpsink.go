// Package httpsink is a local HTTP endpoint for tests: it answers every request with a fixed status and keeps what it
// received, so a test drives a component through its real HTTP client and checks the request it sent.
package httpsink

import (
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
)

// Request is what the sink received.
type Request struct {
	Header http.Header
	Method string
	Path   string
	Query  string
	Body   string
}

// Sink is a running endpoint; it stops with the test.
type Sink struct {
	URL      string
	requests []Request
	mu       sync.Mutex
}

// New starts an endpoint that answers every request with the status.
func New(tb testing.TB, status int) *Sink {
	tb.Helper()

	sink := &Sink{}
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, req *http.Request) {
		body, _ := io.ReadAll(req.Body)

		sink.mu.Lock()
		sink.requests = append(sink.requests, Request{
			Header: req.Header.Clone(), Method: req.Method, Path: req.URL.Path, Query: req.URL.RawQuery,
			Body: string(body),
		})
		sink.mu.Unlock()

		writer.WriteHeader(status)
	}))
	tb.Cleanup(server.Close)

	sink.URL = server.URL

	return sink
}

// Requests returns the requests received so far, oldest first.
func (s *Sink) Requests() []Request {
	s.mu.Lock()
	defer s.mu.Unlock()

	return append([]Request(nil), s.requests...)
}

// Unreachable returns the URL of an endpoint that is not listening any more: a call to it fails to connect.
func Unreachable(tb testing.TB) string {
	tb.Helper()

	server := httptest.NewServer(http.NotFoundHandler())
	url := server.URL
	server.Close()

	return url
}
