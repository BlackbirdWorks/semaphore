package httpclient

import (
	"io"
	"net/http"
	"time"
)

var _ HTTPClient = (*http.Client)(nil)

const defaultHTTPTimeout = 10 * time.Second

// HTTPClient is an interface over [http.Client] to make mock easier.
type HTTPClient interface {
	Do(req *http.Request) (*http.Response, error)
}

// DefaultHTTPClient returns an HTTP client with the default timeout.
func DefaultHTTPClient() *http.Client {
	return NewHTTPClient(defaultHTTPTimeout, nil)
}

// WithTimeout returns an HTTP client with the given timeout.
func WithTimeout(timeout time.Duration) *http.Client {
	return NewHTTPClient(timeout, nil)
}

// NewHTTPClient returns an HTTP client with the given timeout and transport.
func NewHTTPClient(timeout time.Duration, transport http.RoundTripper) *http.Client {
	if timeout <= 0 {
		timeout = defaultHTTPTimeout
	}

	return &http.Client{
		Timeout:   timeout,
		Transport: transport,
	}
}

// IdleCloser is the one capability of a transport that a wrapper must pass on: closing the idle connections of the
// pool below it. [http.Client.CloseIdleConnections] looks for it on the transport of the client, so a wrapper that
// has no such method hides the pool and its connections stay open.
type IdleCloser interface {
	CloseIdleConnections()
}

// IdleCloserOf is what a wrapper of base keeps, once, when it is built, to implement CloseIdleConnections: the method
// of base when it has one (an [http.Transport], or a wrapper that forwards it), else a function that does nothing,
// since a transport without the method has no pool that the caller could close. It is the one place where the
// capability of a transport is looked up.
func IdleCloserOf(base http.RoundTripper) func() {
	if closer, ok := base.(IdleCloser); ok {
		return closer.CloseIdleConnections
	}

	return func() {}
}

// MaxDrain is the most that [Drain] reads from a body that the caller did not read to the end.
const MaxDrain = 64 << 10

// MaxDrainTime is the longest that [Drain] waits for a body that the caller did not read to the end.
const MaxDrainTime = 250 * time.Millisecond

// Drain reads what is left of body, up to [MaxDrain] bytes and for at most [MaxDrainTime]. A client reuses its
// connection only when the body was read to the end before the close; the two bounds keep a peer that never stops
// sending, or that sends a byte at a time, from holding the caller: past either one Drain returns and the close drops
// the connection. Call it before closing the body of every answer:
//
//	defer func() {
//		httpclient.Drain(resp.Body)
//		_ = resp.Body.Close()
//	}()
//
// The close stays at the call site, where the linter that looks for an unclosed body can see it, and it is also what
// ends a read that Drain left behind at the time bound: the read stops at once when the body is closed.
//
// A nil body and [http.NoBody] (the body of a HEAD or a 304 answer) have nothing to read: Drain returns at once.
func Drain(body io.Reader) {
	if body == nil || body == http.NoBody {
		return
	}

	done := make(chan struct{})

	go func() {
		defer close(done)

		_, _ = io.CopyN(io.Discard, body, MaxDrain)
	}()

	timer := time.NewTimer(MaxDrainTime)
	defer timer.Stop()

	select {
	case <-done:
	case <-timer.C:
	}
}
