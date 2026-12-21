// Package httpsink is a local HTTP endpoint for tests: it answers every request with a fixed status and keeps what it
// received, so a test drives a component through its real HTTP client and checks the request it sent.
package httpsink

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/boundedio"
)

// unreachableURL points at a port nothing listens on: ports below 1024 are never handed out as the ephemeral port of
// a test server, so the connection is always refused.
const unreachableURL = "http://127.0.0.1:1"

// maxRequestBytes bounds the request body that the sink keeps (the size of a relay request body limit).
const maxRequestBytes = 1 << 20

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
	failures []error
	// inspected is set by Failures: a test that reads the failures has seen them, so the sink does not fail it.
	inspected atomic.Bool
	mu        sync.Mutex
}

// New starts an endpoint that answers every request with the status.
func New(tb testing.TB, status int) *Sink {
	tb.Helper()

	sink := &Sink{}

	// Registered before Serve: cleanups run in reverse order, so the server shuts down (and a handler that still reads
	// a body ends, recording its refusal) before this check reads the failures.
	tb.Cleanup(func() {
		if !sink.inspected.Load() {
			assert.Empty(tb, sink.Failures(), "the sink refused a request that a test did not expect")
		}
	})

	sink.URL = Serve(tb, sink.handler(status))

	return sink
}

// Serve starts an endpoint with the handler, stops it with the test and returns its URL.
//
// It is not httptest.NewServer: the Close of that one drops the idle connections of [http.DefaultTransport], which
// parallel tests share, and a request of another test that runs at that moment fails with
// "CloseIdleConnections called".
func Serve(tb testing.TB, handler http.Handler) string {
	tb.Helper()

	var lc net.ListenConfig

	listener, err := lc.Listen(context.Background(), "tcp", "127.0.0.1:0")
	require.NoError(tb, err)

	server := &http.Server{ReadHeaderTimeout: time.Minute, Handler: handler}

	done := make(chan struct{})

	go func() {
		defer close(done)

		//nolint:errcheck // best-effort test sink server lifecycle
		_ = server.Serve(listener)
	}()

	tb.Cleanup(func() {
		//nolint:errcheck // best-effort test sink server lifecycle
		_ = server.Shutdown(context.Background())

		<-done
	})

	return "http://" + listener.Addr().String()
}

// Requests returns the requests received so far, oldest first.
func (s *Sink) Requests() []Request {
	s.mu.Lock()
	defer s.mu.Unlock()

	return append([]Request(nil), s.requests...)
}

// Failures returns the requests that the sink refused: a body over the limit, or a body that could not be read. Such a
// request is answered with 413 or 400 and is not in [Sink.Requests]. A test that does not call Failures fails when the
// sink refused a request, so a body that was cut is never taken for an empty one.
func (s *Sink) Failures() []error {
	s.inspected.Store(true)

	s.mu.Lock()
	defer s.mu.Unlock()

	return append([]error(nil), s.failures...)
}

// handler answers every request with the status and keeps what it received.
func (s *Sink) handler(status int) http.Handler {
	return http.HandlerFunc(func(writer http.ResponseWriter, req *http.Request) {
		body, err := boundedio.Read(req.Body, maxRequestBytes)
		if err != nil {
			s.mu.Lock()
			s.failures = append(s.failures,
				fmt.Errorf("%s %s: read the request body: %w", req.Method, req.URL.Path, err))
			s.mu.Unlock()

			code := http.StatusBadRequest
			if boundedio.TooLarge(err) {
				code = http.StatusRequestEntityTooLarge
			}

			writer.WriteHeader(code)

			return
		}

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
