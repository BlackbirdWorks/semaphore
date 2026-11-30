// Package httpsink is a local HTTP endpoint for tests: it answers every request with a fixed status and keeps what it
// received, so a test drives a component through its real HTTP client and checks the request it sent.
package httpsink

import (
	"context"
	"io"
	"net"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// unreachableURL points at a port nothing listens on: ports below 1024 are never handed out as the ephemeral port of
// a test server, so the connection is always refused.
const unreachableURL = "http://127.0.0.1:1"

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
	// Not httptest.NewServer: its Close drops the idle connections of http.DefaultTransport, which parallel tests
	// share, and a request of another test that runs at that moment fails with "CloseIdleConnections called".
	var lc net.ListenConfig

	listener, err := lc.Listen(context.Background(), "tcp", "127.0.0.1:0")
	require.NoError(tb, err)

	server := &http.Server{ReadHeaderTimeout: time.Minute, Handler: sink.handler(status)}

	done := make(chan struct{})

	go func() {
		defer close(done)

		_ = server.Serve(listener)
	}()

	tb.Cleanup(func() {
		_ = server.Shutdown(context.Background())

		<-done
	})

	sink.URL = "http://" + listener.Addr().String()

	return sink
}

// Requests returns the requests received so far, oldest first.
func (s *Sink) Requests() []Request {
	s.mu.Lock()
	defer s.mu.Unlock()

	return append([]Request(nil), s.requests...)
}

// handler answers every request with the status and keeps what it received.
func (s *Sink) handler(status int) http.Handler {
	return http.HandlerFunc(func(writer http.ResponseWriter, req *http.Request) {
		body, _ := io.ReadAll(req.Body)

		s.mu.Lock()
		s.requests = append(s.requests, Request{
			Header: req.Header.Clone(), Method: req.Method, Path: req.URL.Path, Query: req.URL.RawQuery,
			Body: string(body),
		})
		s.mu.Unlock()

		writer.WriteHeader(status)
	})
}

// Unreachable returns the URL of an endpoint that is not listening: a call to it fails with "connection refused".
// The port is fixed, not a closed test server, because the port of a closed server is soon given to another one.
func Unreachable(tb testing.TB) string {
	tb.Helper()

	return unreachableURL
}
