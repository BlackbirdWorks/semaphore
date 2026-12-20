package httpclient

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/blackbirdworks/semaphore/internal/errlog"
)

const (
	schemeHTTPS = "https"
	schemeHTTP  = "http"
)

const defaultHTTPTimeout = 10 * time.Second

// MaxRedirects is the most redirects that the [SameOrigin] policy of the default clients follows.
const MaxRedirects = 5

// Settings of the transport of [NewTransport]: the ones of the stock [http.DefaultTransport].
const (
	dialTimeout           = 30 * time.Second
	dialKeepAlive         = 30 * time.Second
	maxIdleConns          = 100
	idleConnTimeout       = 90 * time.Second
	tlsHandshakeTimeout   = 10 * time.Second
	expectContinueTimeout = 1 * time.Second
)

// MaxDrain is the most that [Drain] reads from a body that the caller did not read to the end.
const MaxDrain = 64 << 10

// MaxDrainTime is the longest that [Drain] waits for a body that the caller did not read to the end.
const MaxDrainTime = 250 * time.Millisecond

var _ HTTPClient = (*http.Client)(nil)

// ErrRedirectRefused is the error of a redirect that the policy of the client does not follow.
var ErrRedirectRefused = errors.New("redirect refused")

// HTTPClient is an interface over [http.Client] to make mock easier.
type HTTPClient interface {
	Do(req *http.Request) (*http.Response, error)
}

// Option changes how [NewHTTPClient] builds a client.
type Option func(*http.Client)

// IdleCloser is the one capability of a transport that a wrapper must pass on: closing the idle connections of the
// pool below it. [http.Client.CloseIdleConnections] looks for it on the transport of the client, so a wrapper that
// has no such method hides the pool and its connections stay open.
type IdleCloser interface {
	CloseIdleConnections()
}

// DefaultHTTPClient returns an HTTP client with the default timeout and the [SameOrigin] redirect policy.
func DefaultHTTPClient() *http.Client {
	return NewHTTPClient(defaultHTTPTimeout, nil)
}

// NoRedirectClient returns an HTTP client with the default timeout that follows no redirect: the answer with the
// redirect status is the result. It is the client of the calls that send a body and a secret to one fixed address (a
// webhook, a chat notifier): a redirect there is never what the operator configured.
func NoRedirectClient() *http.Client {
	client := NewHTTPClient(defaultHTTPTimeout, nil)
	client.CheckRedirect = NoRedirect

	return client
}

// NoRedirect is a [http.Client.CheckRedirect] that follows no redirect: the client returns the answer that holds
// the redirect, with its body open.
func NoRedirect(*http.Request, []*http.Request) error {
	return http.ErrUseLastResponse
}

// SameOrigin is a [http.Client.CheckRedirect] that follows a redirect only to the host of the first request, never from
// https to http (also in a chain), never to an address with credentials, and at most limit times. The host and the
// port must be the ones of the first request, with one exception: the upgrade of http on port 80 to https on port
// 443. So a header with a key, or a signed query, never reaches another host, and a target cannot send the relay to
// an internal or a link-local address (the case of a cloud metadata service).
func SameOrigin(limit int) func(*http.Request, []*http.Request) error {
	return func(req *http.Request, via []*http.Request) error {
		first, previous := via[0].URL, via[len(via)-1].URL

		switch {
		case len(via) > limit:
			return fmt.Errorf("%w: more than %d redirects", ErrRedirectRefused, limit)
		case req.URL.User != nil:
			return fmt.Errorf("%w: to an address with credentials", ErrRedirectRefused)
		case previous.Scheme == schemeHTTPS && req.URL.Scheme != schemeHTTPS:
			return fmt.Errorf("%w: to a lower scheme", ErrRedirectRefused)
		case !strings.EqualFold(req.URL.Hostname(), first.Hostname()):
			return fmt.Errorf("%w: to another host", ErrRedirectRefused)
		case req.URL.Scheme != first.Scheme || redirectPort(req) != redirectPort(via[0]):
			upgrade := first.Scheme == schemeHTTP && redirectPort(via[0]) == "80" &&
				req.URL.Scheme == schemeHTTPS && redirectPort(req) == "443"
			if !upgrade {
				return fmt.Errorf("%w: to another origin", ErrRedirectRefused)
			}
		}

		return nil
	}
}

// redirectPort is the port of the request, the default of its scheme when it names none.
func redirectPort(req *http.Request) string {
	if port := req.URL.Port(); port != "" {
		return port
	}

	if req.URL.Scheme == schemeHTTPS {
		return "443"
	}

	return "80"
}

// WithTimeout returns an HTTP client with the given timeout.
func WithTimeout(timeout time.Duration) *http.Client {
	return NewHTTPClient(timeout, nil)
}

// WithoutTimeout is the option of a client that has no overall timeout: the caller bounds each request with the
// context of the call. It is for a transfer whose size is not known in advance (an upload of a batch to a blob
// store), where a whole-request limit would cut a large body on a slow link.
func WithoutTimeout() Option {
	return func(client *http.Client) {
		client.Timeout = 0
	}
}

// NewHTTPClient returns an HTTP client with the given timeout and transport, and the [SameOrigin] redirect policy. A
// timeout of zero or less is the default timeout, unless [WithoutTimeout] is given.
func NewHTTPClient(timeout time.Duration, transport http.RoundTripper, opts ...Option) *http.Client {
	if timeout <= 0 {
		timeout = defaultHTTPTimeout
	}

	client := &http.Client{
		Timeout:       timeout,
		Transport:     transport,
		CheckRedirect: SameOrigin(MaxRedirects),
	}

	for _, opt := range opts {
		opt(client)
	}

	return client
}

// NewTransport returns a new transport with the settings of the stock [http.DefaultTransport] (proxy from the
// environment, dial and TLS handshake bounds, HTTP/2, idle pool limits). Every call returns its own transport and its
// own connection pool, so the caller can change it and close its idle connections without touching another client.
func NewTransport() *http.Transport {
	return &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           (&net.Dialer{Timeout: dialTimeout, KeepAlive: dialKeepAlive}).DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          maxIdleConns,
		IdleConnTimeout:       idleConnTimeout,
		TLSHandshakeTimeout:   tlsHandshakeTimeout,
		ExpectContinueTimeout: expectContinueTimeout,
	}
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

		errlog.Debug(context.Background(), "CopyN", errlog.ErrRead(io.CopyN(io.Discard, body, MaxDrain)))
	}()

	timer := time.NewTimer(MaxDrainTime)
	defer timer.Stop()

	select {
	case <-done:
	case <-timer.C:
	}
}
