// Package memhttp is an in-memory HTTP network for tests: a [http.RoundTripper] that serves each request from the
// [http.Handler] of its host. There is no DNS, no socket and no goroutine that outlives a request, so a test can run
// it inside a testing/synctest bubble, where the fake clock moves only when every goroutine is blocked.
package memhttp

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"

	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/pkgs/boundedio"
)

// maxBody bounds the request body that the network keeps for a test.
const maxBody = 1 << 20

// ErrNoHost is the error of a request to a host that has no handler.
var ErrNoHost = errors.New("memhttp: no such host")

var _ http.RoundTripper = (*Net)(nil)

var (
	_ http.ResponseWriter = (*streamWriter)(nil)
	_ http.Flusher        = (*streamWriter)(nil)
)

// Request is what a handler received: the request as sent, with its body read.
type Request struct {
	Header http.Header
	Method string
	URL    string
	Body   string
}

type hostEntry struct {
	handler http.Handler
	stream  bool
}

// Net routes requests by host name. The zero value is not usable: use [New].
type Net struct {
	hosts    map[string]hostEntry
	reached  map[int][]chan struct{}
	requests []Request
	mu       sync.Mutex
}

type streamWriter struct {
	header http.Header
	snap   http.Header
	pw     *io.PipeWriter
	ready  chan struct{}
	once   sync.Once
	status int
}

// streamBody is the body of a streamed response: closing it also drops the watch on the context.
type streamBody struct {
	*io.PipeReader

	stop func() bool
}

// New returns an empty network.
func New() *Net {
	return &Net{hosts: map[string]hostEntry{}, reached: map[int][]chan struct{}{}}
}

// Handle serves the requests to host (name or name:port, as in the URL) with handler.
func (n *Net) Handle(host string, handler http.Handler) {
	n.mu.Lock()
	defer n.mu.Unlock()

	n.hosts[host] = hostEntry{handler: handler, stream: false}
}

// HandleStream serves the requests to host with a streaming pipe response, so handlers that flush chunks or hold open
// watch streams return response headers immediately without waiting for the handler to return.
func (n *Net) HandleStream(host string, handler http.Handler) {
	n.mu.Lock()
	defer n.mu.Unlock()

	n.hosts[host] = hostEntry{handler: handler, stream: true}
}

// Requests returns the requests received so far, oldest first. A request is listed before its handler runs.
func (n *Net) Requests() []Request {
	n.mu.Lock()
	defer n.mu.Unlock()

	return append([]Request(nil), n.requests...)
}

// Reached returns a channel that is closed once at least count requests were received.
func (n *Net) Reached(count int) <-chan struct{} {
	n.mu.Lock()
	defer n.mu.Unlock()

	done := make(chan struct{})
	if len(n.requests) >= count {
		close(done)

		return done
	}

	n.reached[count] = append(n.reached[count], done)

	return done
}

// RoundTrip serves the request from the handler of its host. It returns the error of the context as soon as the
// context ends, and the handler sees the same context.
func (n *Net) RoundTrip(req *http.Request) (*http.Response, error) {
	n.mu.Lock()
	entry, ok := n.hosts[req.URL.Host]
	n.mu.Unlock()

	if !ok {
		// a transport closes the body of the request on every path, an error included
		if req.Body != nil {
			//nolint:errcheck // best-effort HTTP body close after reading or on error path
			_ = req.Body.Close()
		}

		return nil, fmt.Errorf("%w: %s", ErrNoHost, req.URL.Host)
	}

	var body []byte

	if req.Body != nil {
		var err error

		body, err = boundedio.Read(req.Body, maxBody)
		//nolint:errcheck // best-effort HTTP body close after reading or on error path
		_ = req.Body.Close()

		if err != nil {
			return nil, fmt.Errorf("memhttp: read request body: %w", err)
		}
	}

	n.record(req, body)

	served := req.Clone(req.Context())
	served.Body = io.NopCloser(bytes.NewReader(body))
	served.RequestURI = req.URL.RequestURI()

	if entry.stream {
		return roundTripStream(req, served, entry.handler)
	}

	recorder := httptest.NewRecorder()
	done := make(chan struct{})

	go func() {
		defer close(done)

		entry.handler.ServeHTTP(recorder, served)
	}()

	select {
	case <-done:
	case <-req.Context().Done():
		return nil, fmt.Errorf("memhttp: %w", req.Context().Err())
	}

	resp := recorder.Result()
	resp.Request = req

	// a real server dates its answers: with the clock of the relay, as the flag sources read it when an answer has none
	if resp.Header.Get("Date") == "" {
		resp.Header.Set("Date", clock.Now().UTC().Format(http.TimeFormat))
	}

	// a real server delimits a body that the handler wrote without a length: the client sees its size
	if resp.ContentLength < 0 && resp.Header.Get("Transfer-Encoding") == "" {
		resp.ContentLength = int64(recorder.Body.Len())
		resp.Header.Set("Content-Length", strconv.FormatInt(resp.ContentLength, 10))
	}

	return resp, nil
}

func (w *streamWriter) Header() http.Header { return w.header }

func (w *streamWriter) WriteHeader(code int) { w.commit(code) }

func (w *streamWriter) Write(p []byte) (int, error) {
	w.commit(http.StatusOK)

	written, err := w.pw.Write(p)
	if err != nil {
		return written, fmt.Errorf("memhttp: write stream: %w", err)
	}

	return written, nil
}

func (w *streamWriter) Flush() { w.commit(http.StatusOK) }

func (w *streamWriter) commit(code int) {
	w.once.Do(func() {
		if code == 0 {
			code = http.StatusOK
		}

		w.status = code
		w.snap = w.header.Clone()
		close(w.ready)
	})
}

func roundTripStream(req, served *http.Request, handler http.Handler) (*http.Response, error) {
	pipeReader, pipeWriter := io.Pipe()
	writer := &streamWriter{header: http.Header{}, pw: pipeWriter, ready: make(chan struct{})}

	go func() {
		defer func() {
			writer.commit(http.StatusOK)

			// a handler that ends because its context ended ends the body with that error, not with a clean end
			_ = pipeWriter.CloseWithError(req.Context().Err())
		}()

		handler.ServeHTTP(writer, served)
	}()

	select {
	case <-writer.ready:
	case <-req.Context().Done():
		//nolint:errcheck // best-effort close in test fake/helper
		_ = pipeReader.Close()
		//nolint:errcheck // best-effort close in test fake/helper
		_ = pipeWriter.Close()

		return nil, fmt.Errorf("memhttp: %w", req.Context().Err())
	}

	if writer.snap.Get("Date") == "" {
		writer.snap.Set("Date", clock.Now().UTC().Format(http.TimeFormat))
	}

	// a transport ends the body with the error of the context, as a real connection does, and a handler that does not
	// watch its context cannot hold the reader
	stop := context.AfterFunc(req.Context(), func() { _ = pipeWriter.CloseWithError(req.Context().Err()) })

	return &http.Response{
		StatusCode:    writer.status,
		Status:        strconv.Itoa(writer.status) + " " + http.StatusText(writer.status),
		Proto:         "HTTP/1.1",
		ProtoMajor:    1,
		ProtoMinor:    1,
		Header:        writer.snap,
		Body:          &streamBody{PipeReader: pipeReader, stop: stop},
		ContentLength: -1,
		Request:       req,
	}, nil
}

func (b *streamBody) Close() error {
	b.stop()

	err := b.PipeReader.Close()
	if err != nil {
		return fmt.Errorf("memhttp: close stream: %w", err)
	}

	return nil
}

func (n *Net) record(req *http.Request, body []byte) {
	n.mu.Lock()
	defer n.mu.Unlock()

	n.requests = append(n.requests, Request{
		Header: req.Header.Clone(), Method: req.Method, URL: req.URL.String(), Body: string(body),
	})

	for count, waiting := range n.reached {
		if len(n.requests) < count {
			continue
		}

		for _, done := range waiting {
			close(done)
		}

		delete(n.reached, count)
	}
}
