package httpstore

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/pkgs/httpclient"
	"github.com/blackbirdworks/semaphore/pkgs/httpsettings"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/tlsroots"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"github.com/blackbirdworks/semaphore/pkgs/urlredact"
)

const (
	// MaxHTTPKeyBytes is the longest key of an http store.
	MaxHTTPKeyBytes = 1024
	// weakModified is the age under which a Last-Modified date is no proof of a change (RFC 9110 section 8.8.2.2):
	// the date has a resolution of one second, so a second write may follow with the same date.
	weakModified = 2 * time.Second
	// The prefixes of the tag the reader holds as the ETag: it remembers which validator it came from.
	tagETag         = "etag:"
	tagLastModified = "lm:"
	tagDigest       = "sha256:"
	tagSeparator    = "|"
	// tagMovedMark ends a tag that came from an address other than the one asked for (a redirect); the sixteen hex
	// characters after it name that address. A space cannot be part of the ETag syntax, and the mark is the last
	// element, so it never meets the date or the digest.
	tagMovedMark = " @"
	tagMovedHex  = 16
	encodingNone = "identity"
)

const headersRedacted = "[redacted]"

// Causes carried by the [*objectstore.FetchError] of an [Store], and by the errors of [New]. They are for
// [errors.Is]; the reader reports only the reason.
var (
	// ErrHTTPKeyRefused is the cause of a key that is not a clean relative slash path (see [storekit.ValidKey]) or that
	// is longer than [MaxHTTPKeyBytes].
	ErrHTTPKeyRefused = errors.New("objectstore: http key refused")
	// ErrHTTPAuth is the cause of a 401 or 403 answer.
	ErrHTTPAuth = errors.New("objectstore: http access refused")
	// errUnauthorized is the cause of a 401 answer: an [ErrHTTPAuth] that the store can tell from a 403.
	errUnauthorized = &unauthorizedError{}
	// ErrHTTPStatus is the cause of an answer with a status the store does not map to a result of its own.
	ErrHTTPStatus = errors.New("objectstore: unexpected http status")
	// ErrHTTPEncoding is the cause of an answer with a Content-Encoding other than identity: the store asks for
	// none and never decodes one.
	ErrHTTPEncoding = errors.New("objectstore: http content encoding refused")
	// ErrHTTPUnboundedBody is the cause of an HTTP/1 answer whose end is marked by nothing but the close of the
	// connection (no Content-Length, not chunked): a body cut short would look complete.
	ErrHTTPUnboundedBody = errors.New("objectstore: http body is not delimited")
	// ErrHTTPRateLimited is the cause of an answer that says the request limit of the server is used up (see
	// [Config.RateLimitHeaders]). The error text names the time the server gives for the reset, when it gives one.
	ErrHTTPRateLimited = errors.New("objectstore: http request limit reached")
	// ErrHTTPThrottled is the cause of the answer of a request that the store did not send, as a throttling answer
	// that says nothing of a request limit (429 or 503 with Retry-After) asked for a wait.
	ErrHTTPThrottled = errors.New("objectstore: throttled by the server, waiting")
	// ErrHTTPDirectory is the cause of a key that the server answers with a directory listing instead of the object
	// (see [Config.DirectoryMedia]). The text names the key. It is not retryable.
	ErrHTTPDirectory = errors.New("objectstore: the key is a directory")
)

var _ objectstore.ObjectStore = (*Store)(nil)

// errValidatorMoved says that a 304 came from another address than the one the held validator was recorded for.
var errValidatorMoved = errors.New("the validator belongs to another address")

// HTTPHeaders are the headers of an [Store]: their values are secrets, so no formatting, logging or encoding of
// the map shows one. Only the names and the count are printed.
type HTTPHeaders map[string]string

// Config is the setting of an [Store].
type Config struct {
	// Tracing are the OpenTelemetry providers of the store: with them enabled every request has a client span and
	// carries the trace context and the baggage of the context of the call. The span is the stock one of the HTTP
	// instrumentation: it records the URL as it is (the base URL has no credentials and no query, and the headers are
	// not recorded). The zero value instruments nothing.
	Tracing tracing.Providers
	// DialContext opens the connections of the store. Nil means a [net.Dialer] bounded by ConnectTimeout, which also
	// refuses a cleartext connection to an address that is not a loopback one (unless AllowCleartext is set). A
	// function set here replaces that dialer and its checks: it is for a caller that owns the transport, such as a
	// test that runs the store over an in-memory connection.
	DialContext func(ctx context.Context, network, address string) (net.Conn, error) `json:"-" yaml:"-"`
	// RoundTripper replaces the transport of the store, with its dialer and its connection pool: the tracing wrapper
	// of Tracing stays around it, so the requests still have their client spans. Nil means the transport of the store.
	// It is for a caller that owns the wire, such as a test that serves the requests from memory: the TLS, client
	// and dial settings of the store do not apply to it. The timeouts, the redirect limit and the headers still do.
	RoundTripper http.RoundTripper `json:"-" yaml:"-"`
	// Headers are sent with every request, for example Authorization. The values are secrets: the store never
	// prints them, and never sends them to another host.
	Headers HTTPHeaders
	// Authorize returns the Authorization header value of one request, for a credential that is made and renewed at
	// run time (a GitHub App installation token). It is called by every Get with the context of the call and the
	// client of the store, so that a request it makes is traced, bounded and secured like the others. It must return
	// an [objectstore.FetchError] for a failure that tells the reader how to treat it; any other error counts as a
	// retryable one. The value is a secret: it must never be in an error text. Nil means no such header.
	Authorize func(ctx context.Context, client *http.Client) (string, error) `json:"-" yaml:"-"`
	// AuthorizeWait, when set, is what is left of a wait that a throttling answer to a request of Authorize asked for.
	// The store keeps it as its own, also when Authorize answered with a credential that is still valid.
	AuthorizeWait func() time.Duration `json:"-" yaml:"-"`
	// Reject is told the Authorization value of a request that the server refused with a 401, so that the credential
	// source can drop it (an installation token that was revoked early). The store then calls Authorize once more
	// and, when that returns another value, repeats the request once with it. Nil means a 401 is only an error.
	Reject func(authorization string) `json:"-" yaml:"-"`
	// Now is the clock of the wait after a throttling answer (see [Store]); nil means [clock.Now] for the dates the
	// server sends and [clock.Mono] for the wait itself. A clock that is set is read for both (a test drives one).
	Now func() time.Time `json:"-" yaml:"-"`
	// ListingBody recognises, by the shape of the body of a 200 answer, the listing that a server sends for a key that
	// is a directory (see [ErrHTTPDirectory]). It is for a server that serves a file with any media type, so that
	// DirectoryMedia cannot tell the two apart. It must be false for every body that a valid file can have. Nil means
	// no body is tested.
	ListingBody func(body []byte) bool `json:"-" yaml:"-"`
	// Client sets the plain fields of the transport of the store (the pool and the waits, see [httpsettings]). The
	// keys of a setting that the store has of its own (the connect and header timeouts), the proxy, the dialer, TLS
	// and the size limits are refused. It is applied before the tracing wrapper, which no key reaches.
	Client map[string]any `json:"-" yaml:"-"`
	// BaseURL is the address the keys are resolved below: https://host/prefix. No credentials, query or fragment.
	BaseURL string
	// Accept is the Accept header of every request. Empty means "*/*".
	Accept string
	// Query is a fixed, already encoded query (a=b&c=d) added to the address of every key, without the "?". It is not
	// secret: the span of every request records the address as it is (url.full), and the error texts of the store can
	// name it. A caller must never put a credential in it; send a credential as a header.
	Query string
	// DirectoryMedia is a media type (for example application/json) that a 200 answer must not have: the server
	// answers a key that is a directory with a listing of that type, and the store refuses it with [ErrHTTPDirectory].
	// Empty means every 200 is the object.
	DirectoryMedia string
	// RemainingHeaders are more headers that carry the number of requests that remain, next to <prefix>Remaining. A
	// count of zero or less closes the store until the reset time on any answer, not only on a 403 or 429 (the
	// retriever of GO Feature Flag for Bitbucket reads X-RateLimit-Limit so). Empty means none. It only counts with
	// RateLimitHeaders.
	RemainingHeaders []string
	// KeySuffix is a fixed path added after the key (for example "/raw"), without credentials or query.
	KeySuffix string
	// RateLimitPrefix is the start of the names of the rate limit headers: <prefix>Remaining and <prefix>Reset. Empty
	// means "X-RateLimit-" (GitHub); "RateLimit-" is the GitLab one. It only counts with RateLimitHeaders.
	RateLimitPrefix string
	// CABundlePEM holds certificate authorities trusted in addition to the system roots.
	CABundlePEM []byte
	// ConnectTimeout bounds the dial, and the TLS handshake on its own. Zero means
	// [storekit.DefaultHTTPConnectTimeout]. The timeouts are at most [storekit.MaxHTTPTimeout] and not negative.
	ConnectTimeout time.Duration
	// HeaderTimeout bounds the wait for the response headers. Zero means [storekit.DefaultHTTPHeaderTimeout].
	HeaderTimeout time.Duration
	// RequestTimeout bounds one Get, body included. Zero means [storekit.DefaultHTTPRequestTimeout].
	RequestTimeout time.Duration
	// MaxRedirects is the number of redirects followed: zero follows none. A negative value means
	// [storekit.DefaultHTTPMaxRedirects].
	MaxRedirects int
	// MinTLSVersion is a tls.Version constant. Zero, and anything below TLS 1.2, mean TLS 1.2.
	MinTLSVersion uint16
	// AllowCleartext lets the store use http:// for a host that is not a loopback address.
	AllowCleartext bool
	// RateLimitHeaders makes the store read the headers of a server that tells its request limit
	// (X-RateLimit-Remaining, X-RateLimit-Reset, Retry-After): a 403 that says the limit is used up is a throttling
	// answer, not a refusal.
	RateLimitHeaders bool
	// KeyAsSegment sends the whole key as one path segment: every "/" of the key is sent as %2F (and "." as %2E, "+"
	// as %2B), as the repository files API of GitLab wants it. Otherwise each element of the key is a path segment.
	KeyAsSegment bool
}

// Store is an [objectstore.ObjectStore] over an HTTP server (a static file host, an object store behind a CDN, an
// internal service): a Get of a key is a GET of <BaseURL>/<key>. See docs/userguide/integrations/retrievers/http.md.
//
// The ETag the reader holds is a tag that remembers the validator it came from: the ETag of the server ("etag:..."),
// the Last-Modified date together with the digest of the body ("lm:...") or the digest of the body alone
// ("sha256:..."). When the key was served from an address other than the one asked for (a redirect), the first two tags
// end with a mark that names that address: a validator is only good for the resource it came from, so a 304 or a 200
// with the same ETag from another address is no proof (the object is read again, without a condition). A conditional
// Get sends If-None-Match for the first, If-Modified-Since for the second and nothing for the third. A 304 costs no
// body. A 200 whose validator equals the one held (a server that ignores conditional requests) is answered with
// [objectstore.ErrNotModified] too. A 304 counts only for a request that was conditional, and a Last-Modified date less
// than two seconds older than the answer is not used as a validator (the digest of the body alone is), so a second
// write within the same second is seen.
//
// A throttling answer (429 or 503) that asks for a wait (Retry-After) closes the store for that long, for every key;
// a Retry-After of another answer (408, 500) closes nothing. Until then every Get
// returns the same retryable throttling error, with the time that is left, and sends no request. The wait is kept in
// full; a later end extends it and an earlier one never shortens it.
//
// With [Config.RateLimitHeaders] an answer that says the request limit is used up also closes the store for a while,
// like the retriever of GO Feature Flag, which does not call GitHub before the reset time: the store remembers, in
// memory, the time the server gives (the X-RateLimit-Reset time when no request remains, or now plus the Retry-After
// wait; the later one when both are given). Until then every Get returns the same retryable throttling error at once
// and sends no request, and after it the next Get goes out normally. The time is taken as the server gives it: no
// upper bound is applied to the reset time, as GO Feature Flag has none; a reset that is already past closes nothing.
//
// VersionID is not supported: a request for one is answered with [objectstore.ErrNotFound]. Besides its connection
// pool and that closing time the store holds no state and is safe for concurrent use.
type Store struct {
	objectstore.NoLifecycle

	listing        func(body []byte) bool
	denied         error // the last 401 that dropped the credential, while no new credential could be had; under mu
	transport      *http.Transport
	headers        map[string]string
	authorize      func(ctx context.Context, client *http.Client) (string, error)
	authorizeWait  func() time.Duration
	reject         func(authorization string)
	now            func() time.Time
	client         *http.Client
	wait           storekit.Hold // the wait the server asked the connection for, on [Store.elapsed]
	origin         string
	accept         string
	query          string
	directory      string
	suffix         string
	remaining      string
	reset          string
	base           string
	extra          []string
	requestTimeout time.Duration
	mu             sync.Mutex
	rateLimit      bool
	segment        bool
}

// unauthorizedError is the 401 form of [ErrHTTPAuth]: it prints and matches as it does.
type unauthorizedError struct{}

// Format implements [fmt.Formatter]: every verb prints the count and never a value.
func (h HTTPHeaders) Format(f fmt.State, _ rune) {
	//nolint:errcheck // fmt.State.Write errors cannot be returned from Format
	_, _ = f.Write([]byte("HTTPHeaders{" + strconv.Itoa(len(h)) + " " + headersRedacted + "}"))
}

// MarshalJSON implements [json.Marshaler]: a value is never written.
func (HTTPHeaders) MarshalJSON() ([]byte, error) {
	out, err := json.Marshal(headersRedacted, jsonkit.Wire())
	if err != nil {
		return nil, fmt.Errorf("headers: %w", err)
	}

	return out, nil
}

// LogValue implements [slog.LogValuer].
func (HTTPHeaders) LogValue() slog.Value { return slog.StringValue(headersRedacted) }

// MarshalYAML implements the Marshaler of gopkg.in/yaml.v3, which writes a map without asking for the other hooks.
func (HTTPHeaders) MarshalYAML() (any, error) { return headersRedacted, nil }

// tlsConfig is the TLS setting of the transport: TLS 1.2 or the version of the setting, and the system roots with
// the CA bundle of the setting added.
func tlsConfig(cfg *Config) (*tls.Config, error) {
	tlsCfg := &tls.Config{MinVersion: max(cfg.MinTLSVersion, tls.VersionTLS12)}

	if len(cfg.CABundlePEM) == 0 {
		return tlsCfg, nil
	}

	pool, err := tlsroots.Pool(cfg.CABundlePEM)
	if err != nil {
		return nil, fmt.Errorf("%w: the CA bundle holds no certificate", objectstore.ErrInvalidConfig)
	}

	tlsCfg.RootCAs = pool

	return tlsCfg, nil
}

// ClientTyped names the keys of the client section that a connection of the HTTP kinds has a setting of its own for.
func ClientTyped() map[string]string {
	return map[string]string{
		"TLSHandshakeTimeout":   "use timeouts.connect",
		"ResponseHeaderTimeout": "use timeouts.responseHeader",
	}
}

// New checks the setting and returns the store. A cleartext address is accepted only for a loopback host,
// or when [Config.AllowCleartext] is set.
func New(cfg *Config) (*Store, error) {
	base, err := storekit.ParseBaseURL(cfg.BaseURL, cfg.AllowCleartext)
	if err != nil {
		return nil, fmt.Errorf("check base url: %w", err)
	}

	headers, err := checkHeaders(cfg.Headers)
	if err != nil {
		return nil, err
	}

	tlsCfg, err := tlsConfig(cfg)
	if err != nil {
		return nil, err
	}

	err = checkTimeouts(cfg)
	if err != nil {
		return nil, err
	}

	redirects := cfg.MaxRedirects
	if redirects < 0 {
		redirects = storekit.DefaultHTTPMaxRedirects
	}

	if redirects > storekit.MaxHTTPRedirects {
		return nil, fmt.Errorf("%w: at most %d redirects", objectstore.ErrInvalidConfig, storekit.MaxHTTPRedirects)
	}

	connect := positiveOr(cfg.ConnectTimeout, storekit.DefaultHTTPConnectTimeout)
	dialer := &net.Dialer{Timeout: connect}

	if base.Scheme == storekit.SchemeHTTP && !cfg.AllowCleartext {
		// the rule holds for the address that is dialled, not only for the host name that was written
		dialer.Control = storekit.LoopbackOnly
	}

	// no Proxy: the store talks to the address it is given, like the clients of the connection factory
	dial := dialer.DialContext
	if cfg.DialContext != nil {
		dial = cfg.DialContext
	}

	transport := &http.Transport{
		TLSClientConfig:        tlsCfg,
		DialContext:            dial,
		TLSHandshakeTimeout:    connect,
		ResponseHeaderTimeout:  positiveOr(cfg.HeaderTimeout, storekit.DefaultHTTPHeaderTimeout),
		MaxResponseHeaderBytes: storekit.MaxHeaderBytes,
		IdleConnTimeout:        storekit.IdleTimeout,
		MaxIdleConns:           storekit.MaxIdle,
		MaxIdleConnsPerHost:    storekit.MaxIdle,
		// the checksums of the listed objects cover the bytes as served: nothing is decoded on the way
		DisableCompression: true,
		ForceAttemptHTTP2:  true,
	}

	err = httpsettings.Apply(transport, cfg.Client, ClientTyped(), "client")
	if err != nil {
		return nil, fmt.Errorf("%w: %w", objectstore.ErrInvalidConfig, err)
	}

	requestTimeout := positiveOr(cfg.RequestTimeout, storekit.DefaultHTTPRequestTimeout)

	var trip http.RoundTripper = transport
	if cfg.RoundTripper != nil {
		trip = cfg.RoundTripper
	}

	return &Store{
		transport: transport,
		client: &http.Client{
			Transport:     cfg.Tracing.Transport(trip),
			Timeout:       requestTimeout,
			CheckRedirect: storekit.HTTPRedirectPolicy(redirects),
		},
		headers:        headers,
		authorize:      cfg.Authorize,
		authorizeWait:  cfg.AuthorizeWait,
		reject:         cfg.Reject,
		base:           strings.TrimRight(base.EscapedPath(), "/"),
		origin:         base.Scheme + "://" + base.Host,
		requestTimeout: requestTimeout,
		accept:         cfg.Accept,
		query:          queryOf(cfg.Query),
		rateLimit:      cfg.RateLimitHeaders,
		directory:      cfg.DirectoryMedia,
		listing:        cfg.ListingBody,
		extra:          canonicalNames(cfg.RemainingHeaders),
		now:            cfg.Now,
		suffix:         cfg.KeySuffix,
		segment:        cfg.KeyAsSegment,
		remaining: rateLimitHeader(
			cfg.RateLimitPrefix,
			"Remaining",
		),
		reset: rateLimitHeader(cfg.RateLimitPrefix, "Reset"),
	}, nil
}

// checkTimeouts refuses a negative timeout and one above [storekit.MaxHTTPTimeout].
func checkTimeouts(cfg *Config) error {
	for _, limit := range []time.Duration{
		cfg.ConnectTimeout, cfg.HeaderTimeout, cfg.RequestTimeout,
	} {
		if limit < 0 || limit > storekit.MaxHTTPTimeout {
			return fmt.Errorf(
				"%w: a timeout is at most %s and not negative",
				objectstore.ErrInvalidConfig,
				storekit.MaxHTTPTimeout,
			)
		}
	}

	return nil
}

// canonicalNames is the header names in their canonical form.
func canonicalNames(names []string) []string {
	out := make([]string, len(names))
	for i, name := range names {
		out[i] = http.CanonicalHeaderKey(name)
	}

	return out
}

// rateLimitHeader is the name of a rate limit header: the prefix (X-RateLimit- when empty) and the name.
func rateLimitHeader(prefix, name string) string {
	return positiveString(prefix, "X-RateLimit-") + name
}

// queryOf is the query as it ends the address of a key: the setting with its "?", or nothing.
func queryOf(query string) string {
	if query == "" {
		return ""
	}

	return "?" + query
}

func positiveString(value, fallback string) string {
	if value != "" {
		return value
	}

	return fallback
}

func positiveOr(value, fallback time.Duration) time.Duration {
	if value > 0 {
		return value
	}

	return fallback
}

// Format implements [fmt.Formatter]: the store prints its origin and base path, never a header.
func (s *Store) Format(f fmt.State, _ rune) {
	//nolint:errcheck // fmt.State.Write errors cannot be returned from Format
	_, _ = f.Write([]byte("HTTPStore{" + s.origin + s.base + "}"))
}

// CloseIdleConnections closes the idle connections of the pool.
func (s *Store) CloseIdleConnections() {
	s.client.CloseIdleConnections()
	s.transport.CloseIdleConnections()
}

func checkHeaders(in HTTPHeaders) (map[string]string, error) {
	out := make(map[string]string, len(in))

	for name, value := range in {
		err := storekit.CheckHTTPHeaderName(name)
		if err != nil {
			return nil, fmt.Errorf("check header name: %w", err)
		}

		err = storekit.CheckHTTPHeaderValue(value)
		if err != nil {
			return nil, fmt.Errorf("header %s: %w", name, err)
		}

		canonical := http.CanonicalHeaderKey(name)
		if _, dup := out[canonical]; dup {
			return nil, fmt.Errorf("%w: %s is set twice", storekit.ErrHTTPHeader, canonical)
		}

		out[canonical] = value
	}

	return out, nil
}

func (*unauthorizedError) Error() string { return ErrHTTPAuth.Error() }

func (*unauthorizedError) Unwrap() error { return ErrHTTPAuth }

// ValidHTTPKey reports whether key is a clean relative slash path of at most [MaxHTTPKeyBytes] bytes.
func ValidHTTPKey(key string) bool { return len(key) <= MaxHTTPKeyBytes && storekit.ValidKey(key) }

// Get implements [objectstore.ObjectStore]. See [Store] for the rules.
func (s *Store) Get(ctx context.Context, req objectstore.GetRequest) (objectstore.Object, error) {
	err := ctx.Err()
	if err != nil {
		return objectstore.Object{}, fmt.Errorf("fetch object: %w", storekit.Interrupted(err))
	}

	if !ValidHTTPKey(req.Key) {
		return objectstore.Object{}, &objectstore.FetchError{Err: ErrHTTPKeyRefused, Reason: objectstore.ReasonDenied}
	}

	if req.VersionID != "" {
		return objectstore.Object{}, objectstore.ErrNotFound
	}

	err = s.closed()
	if err != nil {
		return objectstore.Object{}, err
	}

	ctx, cancel := context.WithTimeout(ctx, s.requestTimeout)
	defer cancel()

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodGet, s.keyURL(req.Key), http.NoBody)
	if err != nil {
		return objectstore.Object{}, &objectstore.FetchError{Err: ErrHTTPKeyRefused, Reason: objectstore.ReasonDenied}
	}

	for name, value := range s.headers {
		httpReq.Header.Set(name, value)
	}

	auth := ""

	if s.authorize != nil {
		var authErr error

		auth, authErr = s.authorize(ctx, s.client)
		// a request for the credential is a request of the connection: its asked wait holds the connection too
		s.keepAuthorizeWait()

		if authErr != nil {
			return objectstore.Object{}, s.authFailure(authErr)
		}

		err = s.closed()
		if err != nil {
			return objectstore.Object{}, err
		}

		httpReq.Header.Set("Authorization", auth)
	}

	httpReq.Header.Set("Accept", positiveString(s.accept, "*/*"))
	httpReq.Header.Set("Accept-Encoding", encodingNone)
	httpReq.Header.Set("User-Agent", storekit.UserAgent)

	obj, err := s.fetchWithRetry(ctx, httpReq, auth, req)

	if errors.Is(err, ErrHTTPDirectory) {
		return objectstore.Object{}, &objectstore.FetchError{
			Err: fmt.Errorf("%w: %q", ErrHTTPDirectory, req.Key), Reason: objectstore.ReasonDenied,
		}
	}

	return obj, err
}

// fetchWithRetry is the fetch, repeated once after a 401 when the credential source gives another credential, and
// the memory of the last 401 that dropped the credential.
func (s *Store) fetchWithRetry(
	ctx context.Context, httpReq *http.Request, auth string, req objectstore.GetRequest,
) (objectstore.Object, error) {
	obj, err := s.fetchAgain(httpReq, req.ETag, max(req.Limit, 0))
	drops := s.reject != nil && auth != ""

	if drops && errors.Is(err, errUnauthorized) {
		obj, err = s.retryRefused(ctx, httpReq, auth, req, err)
	}

	s.remember(err, drops)

	return obj, err
}

// authFailure is the error of a read that has no credential. While the source pauses its exchanges after a 401 dropped
// the credential, the answer is that 401: what the server said is more useful than "not due yet", and a source that
// answers 401 for another reason than a revoked token keeps saying so.
func (s *Store) authFailure(authErr error) error {
	if errors.Is(authErr, ErrGitHubAppExchangePaused) {
		s.mu.Lock()
		denied := s.denied
		s.mu.Unlock()

		if denied != nil {
			return denied
		}
	}

	return asFetchError(authErr)
}

// keepAuthorizeWait holds the connection for the wait that a request for the credential was asked for.
func (s *Store) keepAuthorizeWait() {
	if s.authorizeWait != nil {
		s.wait.Extend(s.elapsed(), s.authorizeWait(), ErrHTTPThrottled)
	}
}

// remember keeps the 401 of a read that had a credential to drop, and forgets it after any other answer.
func (s *Store) remember(err error, dropsCredential bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if dropsCredential && errors.Is(err, errUnauthorized) {
		s.denied = err
	} else {
		s.denied = nil
	}
}

// fetchAgain is one fetch, repeated without a condition when the answer came from another address than the validator
// did.
func (s *Store) fetchAgain(httpReq *http.Request, held string, limit int64) (objectstore.Object, error) {
	obj, err := s.fetch(httpReq, held, limit)
	if errors.Is(err, errValidatorMoved) {
		return s.fetch(httpReq, "", limit)
	}

	return obj, err
}

// retryRefused is called after a 401: it tells the credential source that auth was refused, asks it for the
// credential once more and, when that is another value, repeats the request once with it. When the source has no
// other value to give (it paces its exchanges), the 401 is the answer.
func (s *Store) retryRefused(
	ctx context.Context, httpReq *http.Request, auth string, req objectstore.GetRequest, refused error,
) (objectstore.Object, error) {
	s.reject(auth)

	fresh, err := s.authorize(ctx, s.client)
	if err != nil || fresh == auth {
		return objectstore.Object{}, refused
	}

	httpReq = httpReq.Clone(ctx)
	httpReq.Header.Set("Authorization", fresh)

	return s.fetchAgain(httpReq, req.ETag, max(req.Limit, 0))
}

// asFetchError keeps a fetch error and makes a retryable one of any other error.
func asFetchError(err error) error {
	_, ok := errors.AsType[*objectstore.FetchError](err)
	if ok {
		return err
	}

	return &objectstore.FetchError{Err: err, Reason: objectstore.ReasonError, Retryable: true}
}

// current is the time of the store.
func (s *Store) current() time.Time {
	if s.now != nil {
		return s.now()
	}

	return clock.Now()
}

// elapsed is the time of the wait after a throttling answer: elapsed time, which a step of the system clock does not
// change (the clock of the module, unless a test injects one).
func (s *Store) elapsed() time.Time {
	if s.now != nil {
		return s.now()
	}

	return clock.Mono()
}

// closed returns the throttling error while the store must not call the server, else nil. The wait is decided on
// elapsed time; the date in the message is the wall date at which that wait ends.
func (s *Store) closed() error {
	err := s.wait.Refuse(s.elapsed(), s.current())
	if err != nil {
		return fmt.Errorf("fetch object: %w", err)
	}

	return nil
}

// holdAnswer makes the one hold of an answer, with one cause and one deadline: it is called once for every answer.
// The server asks for no request before the reset time of its request limit or the wait of a throttling answer,
// whichever is the later: a 429, a 503 or a rate limit answer. No other answer holds for its wait: with no upper limit,
// one header on a broken answer (408, 500) must not stop flag changes from arriving. The reset time is not capped: like
// GO Feature Flag, the store waits for the full reset time the server sends. The reset time is a date of the server: it
// is turned into a wait once, and the store then follows elapsed time. It returns the date at which the hold in force
// ends (zero when this answer holds nothing; when answers cross, the later hold stays, not the one of this answer).
func (s *Store) holdAnswer(resp *http.Response, wait time.Duration) time.Time {
	limited := s.limitReached(resp)
	// elapsed time first, then the date, as in closed: both show the same end of the hold
	arrived, now := s.elapsed(), s.current()

	var left, reset time.Duration

	if limited || resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode == http.StatusServiceUnavailable {
		left = max(wait, 0)
	}

	// a server with extra headers tells its count on every answer, and GO Feature Flag reads it on every one
	if limited || s.rateLimit && len(s.extra) > 0 {
		reset = s.resetWait(resp, now)
	}

	cause := ErrHTTPThrottled
	if limited || reset > 0 {
		cause = ErrHTTPRateLimited
	}

	if left = max(left, reset); left <= 0 {
		return time.Time{}
	}

	// the hold in force, which a slower answer of another request may have set before this one
	return now.Add(s.wait.Extend(arrived, left, cause)).UTC()
}

// resetWait is the wait from now to the reset time of the request limit, when the answer says that the reset time
// counts: no request remains, or it is a 429 that does not say how many remain. Else it is zero.
func (s *Store) resetWait(resp *http.Response, now time.Time) time.Duration {
	remaining := strings.TrimSpace(resp.Header.Get(s.remaining))
	if !s.noneLeft(resp) && (remaining != "" || resp.StatusCode != http.StatusTooManyRequests) {
		return 0
	}

	return resetIn(resp, s.reset, now)
}

// resetIn is the wait from now to the reset time in the header of that name, zero when it names none.
func resetIn(resp *http.Response, name string, now time.Time) time.Duration {
	reset, err := strconv.ParseInt(strings.TrimSpace(resp.Header.Get(name)), 10, 64)
	if err != nil || reset <= 0 {
		return 0
	}

	return untilReset(reset, now)
}

// untilReset is the wait from now to the reset time (Unix seconds). A reset time too far away to be a duration is the
// longest duration: the test is made on the seconds, before they become a time, which would wrap for a huge value.
func untilReset(reset int64, now time.Time) time.Duration {
	if reset-now.Unix() >= math.MaxInt64/int64(time.Second) {
		return math.MaxInt64
	}

	return time.Unix(reset, 0).Sub(now)
}

// fetch sends the request, conditional on the held tag, and maps the answer.
func (s *Store) fetch(httpReq *http.Request, held string, limit int64) (objectstore.Object, error) {
	httpReq = httpReq.Clone(httpReq.Context())
	conditional := setValidator(httpReq, held)

	resp, err := s.client.Do(httpReq)
	if err != nil {
		return objectstore.Object{}, fmt.Errorf(
			"send request: %w", storekit.TransportFailure(urlredact.RedactURLError(err)),
		)
	}

	defer func() {
		httpclient.Drain(resp.Body)
		//nolint:errcheck // best-effort HTTP body close after reading or on error path
		_ = resp.Body.Close()
	}()

	return s.answer(resp, movedMark(httpReq, resp), held, conditional, limit)
}

// movedMark names the address that served the answer when it is not the one asked for, else it is empty.
func movedMark(asked *http.Request, resp *http.Response) string {
	if resp.Request == nil || resp.Request.URL.String() == asked.URL.String() {
		return ""
	}

	sum := sha256.Sum256([]byte(resp.Request.URL.String()))

	return tagMovedMark + hex.EncodeToString(sum[:])[:tagMovedHex]
}

// splitTag separates the mark of a moved answer from the rest of the tag.
func splitTag(tag string) (string, string) {
	cut := len(tag) - len(tagMovedMark) - tagMovedHex
	if cut > 0 && tag[cut:cut+len(tagMovedMark)] == tagMovedMark {
		return tag[:cut], tag[cut:]
	}

	return tag, ""
}

// keyURL is the address of a key. Every element of the key is escaped as one path segment, so a "%", "?", "#" or
// ";" in a key is data and never a delimiter, and the key cannot leave the base path (a valid key has no "." or ".."
// element and does not start with a slash: see [ValidHTTPKey]).
func (s *Store) keyURL(key string) string {
	if s.segment {
		return s.origin + s.base + "/" + segmentOf(key) + s.suffix + s.query
	}

	parts := strings.Split(key, "/")
	for i, part := range parts {
		parts[i] = url.PathEscape(part)
	}

	return s.origin + s.base + "/" + strings.Join(parts, "/") + s.suffix + s.query
}

// segmentOf escapes a key as one path segment: "/" is %2F, and "." and "+" are sent encoded too, which a server that
// reads the segment as a file name needs and which it decodes to the same bytes.
func segmentOf(key string) string {
	return strings.ReplaceAll(strings.ReplaceAll(url.PathEscape(key), ".", "%2E"), "+", "%2B")
}

// setValidator makes the request conditional from the tag the reader holds, and reports whether it did. A tag the
// store does not know (a digest, or one of another store) makes no condition.
func setValidator(req *http.Request, tag string) bool {
	tag, _ = splitTag(tag)

	switch {
	case strings.HasPrefix(tag, tagETag):
		if storekit.CheckHTTPHeaderValue(tag[len(tagETag):]) == nil {
			req.Header.Set("If-None-Match", tag[len(tagETag):])

			return true
		}
	case strings.HasPrefix(tag, tagLastModified):
		date, _, _ := strings.Cut(tag[len(tagLastModified):], tagSeparator)

		_, err := http.ParseTime(date)
		if err == nil {
			req.Header.Set("If-Modified-Since", date)

			return true
		}
	}

	return false
}

// answer maps the response to the results of [objectstore.ObjectStore].
func (s *Store) answer(
	resp *http.Response, mark, held string, conditional bool, limit int64,
) (objectstore.Object, error) {
	status := resp.StatusCode
	wait := storekit.RetryAfterAt(resp.Header.Get("Retry-After"), s.current())

	until := s.holdAnswer(resp, wait)

	switch {
	case status == http.StatusOK && s.directory != "" && mediaType(resp) == s.directory:
		return objectstore.Object{}, &objectstore.FetchError{Err: ErrHTTPDirectory, Reason: objectstore.ReasonDenied}
	case status == http.StatusOK:
		return readOK(resp, mark, held, limit, s.listing)
	case status == http.StatusNotModified && conditional:
		// only for a request that asked for it: a 304 to an unconditional request proves nothing, and a 304 that
		// names another ETag than the one sent says that the held object is not the current one
		if contradicts(resp.Header.Get("ETag"), held) {
			return objectstore.Object{}, &objectstore.FetchError{
				Err:    statusError(status),
				Reason: objectstore.ReasonError,
			}
		}

		// the validator was recorded for another address: the 304 says nothing about the object of this one
		if _, heldMark := splitTag(held); heldMark != mark {
			return objectstore.Object{}, errValidatorMoved
		}

		return objectstore.Object{}, objectstore.ErrNotModified
	case status == http.StatusNotFound, status == http.StatusGone:
		return objectstore.Object{}, objectstore.ErrNotFound
	}

	return objectstore.Object{}, s.failure(resp, wait, until)
}

// failure maps an answer that is neither the object, nor unchanged, nor missing.
func (s *Store) failure(resp *http.Response, wait time.Duration, until time.Time) error {
	status := resp.StatusCode

	switch {
	case s.limitReached(resp):
		return &objectstore.FetchError{
			Err:        s.limitError(resp, until),
			Reason:     objectstore.ReasonError,
			Retryable:  true,
			Throttled:  true,
			RetryAfter: wait,
		}
	case status == http.StatusUnauthorized:
		return &objectstore.FetchError{Err: errUnauthorized, Reason: objectstore.ReasonDenied}
	case status == http.StatusForbidden:
		return &objectstore.FetchError{Err: ErrHTTPAuth, Reason: objectstore.ReasonDenied}
	case status == http.StatusTooManyRequests:
		return &objectstore.FetchError{
			Err: statusError(
				status,
			), Reason: objectstore.ReasonError, Retryable: true, Throttled: true, RetryAfter: wait,
		}
	case status >= http.StatusInternalServerError, status == http.StatusRequestTimeout:
		return &objectstore.FetchError{
			Err:        statusError(status),
			Reason:     objectstore.ReasonError,
			Retryable:  true,
			RetryAfter: wait,
		}
	case status >= http.StatusBadRequest:
		// the other client errors do not pass by themselves
		return &objectstore.FetchError{Err: statusError(status), Reason: objectstore.ReasonDenied}
	}

	// 1xx, a 2xx that is not the object (206, 204), a 3xx that was not followed, a 304 to an unconditional request
	return &objectstore.FetchError{Err: statusError(status), Reason: objectstore.ReasonError}
}

// limitReached reports a 403 or 429 of a server that tells its request limit and says it is used up: no requests
// remain, or it asks for a wait. A plain 403 is a refusal. Without [Config.RateLimitHeaders] only a 429 is throttling.
func (s *Store) limitReached(resp *http.Response) bool {
	if !s.rateLimit || resp.StatusCode != http.StatusForbidden && resp.StatusCode != http.StatusTooManyRequests {
		return false
	}

	return resp.StatusCode == http.StatusTooManyRequests || resp.Header.Get("Retry-After") != "" || s.noneLeft(resp)
}

// noneLeft reports an answer that says no request remains: <prefix>Remaining is 0, or one of [Config.RemainingHeaders]
// is zero or less.
func (s *Store) noneLeft(resp *http.Response) bool {
	return limitHeadersSayNone(resp, s.remaining, s.extra)
}

// limitHeadersSayNone reports that the header remaining is 0, or that one of the extra headers is zero or less.
func limitHeadersSayNone(resp *http.Response, remaining string, extra []string) bool {
	if strings.TrimSpace(resp.Header.Get(remaining)) == "0" {
		return true
	}

	for _, name := range extra {
		left, err := strconv.Atoi(strings.TrimSpace(resp.Header.Get(name)))
		if err == nil && left <= 0 {
			return true
		}
	}

	return false
}

// limitError is the cause of a throttling answer. When the store holds, it names the date at which the hold ends
// (until, in UTC): the one that the later reads show, so the owner never reads two dates for one hold. Without a hold
// it names the reset time of the server (a Unix time), when the answer has one, and nothing else of the answer.
func (s *Store) limitError(resp *http.Response, until time.Time) error {
	if !until.IsZero() {
		return fmt.Errorf(
			"%w: %d, no request before %s", ErrHTTPRateLimited, resp.StatusCode, until.Format(time.RFC3339))
	}

	reset, err := strconv.ParseInt(strings.TrimSpace(resp.Header.Get(s.reset)), 10, 64)
	if err != nil || reset <= 0 {
		return fmt.Errorf("%w: %d", ErrHTTPRateLimited, resp.StatusCode)
	}

	at := time.Unix(reset, 0).UTC().Format(time.RFC3339)

	return fmt.Errorf("%w: %d, resets at %s", ErrHTTPRateLimited, resp.StatusCode, at)
}

// contradicts reports a 304 whose ETag differs (weak comparison) from the ETag the request carried.
func contradicts(answered, held string) bool {
	held, _ = splitTag(held)

	answered = strings.TrimSpace(answered)
	if answered == "" || !strings.HasPrefix(held, tagETag) {
		return false
	}

	return strings.TrimPrefix(answered, "W/") != strings.TrimPrefix(held[len(tagETag):], "W/")
}

// mediaType is the media type of the Content-Type of the response, lower case, without parameters.
func mediaType(resp *http.Response) string {
	media, _, _ := strings.Cut(resp.Header.Get("Content-Type"), ";")

	return strings.ToLower(strings.TrimSpace(media))
}

// lastModified is the Last-Modified header of a response, zero when it has none or does not parse.
func lastModified(resp *http.Response) time.Time {
	date, err := http.ParseTime(strings.TrimSpace(resp.Header.Get("Last-Modified")))
	if err != nil {
		return time.Time{}
	}

	return date
}

func statusError(status int) error { return fmt.Errorf("%w: %d", ErrHTTPStatus, status) }

// readOK reads a 200.
func readOK(
	resp *http.Response, mark, held string, limit int64, listing func([]byte) bool,
) (objectstore.Object, error) {
	encoding := strings.TrimSpace(resp.Header.Get("Content-Encoding"))
	if encoding != "" && !strings.EqualFold(encoding, encodingNone) {
		return objectstore.Object{}, &objectstore.FetchError{Err: ErrHTTPEncoding, Reason: objectstore.ReasonDenied}
	}

	serverTag := ""

	if etag := strings.TrimSpace(resp.Header.Get("ETag")); etag != "" {
		serverTag = tagETag + etag + mark

		// a server that ignores If-None-Match: the body is not read
		if held == serverTag {
			return objectstore.Object{}, objectstore.ErrNotModified
		}
	}

	if unbounded(resp) {
		return objectstore.Object{}, &objectstore.FetchError{
			Err:    ErrHTTPUnboundedBody,
			Reason: objectstore.ReasonDenied,
		}
	}

	var length *int64
	if resp.ContentLength >= 0 {
		length = &resp.ContentLength
	}

	body, err := storekit.ReadBody(resp.Body, length, limit)
	if err != nil {
		return objectstore.Object{}, fmt.Errorf("http response: %w", err)
	}

	if isListing(listing, body) {
		return objectstore.Object{}, &objectstore.FetchError{Err: ErrHTTPDirectory, Reason: objectstore.ReasonDenied}
	}

	if serverTag != "" {
		return objectstore.Object{Bytes: body, ETag: serverTag, Modified: lastModified(resp)}, nil
	}

	sum := sha256.Sum256(body)
	tag := tagDigest + hex.EncodeToString(sum[:])

	modified := strings.TrimSpace(resp.Header.Get("Last-Modified"))

	date, parseErr := http.ParseTime(modified)
	if parseErr == nil && !recent(resp, date) {
		tag = tagLastModified + modified + tagSeparator + hex.EncodeToString(sum[:]) + mark
	}

	// the same date and the same bytes: unchanged, whatever the server did with the condition
	if tag == held {
		return objectstore.Object{}, objectstore.ErrNotModified
	}

	return objectstore.Object{Bytes: body, ETag: tag, Modified: lastModified(resp)}, nil
}

// isListing reports a body that the listing test of the store takes for the listing of a directory.
func isListing(listing func([]byte) bool, body []byte) bool { return listing != nil && listing(body) }

// unbounded reports an HTTP/1 answer whose body only the close of the connection delimits: a cut cannot be told from
// the end. A flag set file has no checksum of its own, and the reader keeps the tag of a file it rejected.
func unbounded(resp *http.Response) bool {
	return resp.ContentLength < 0 && resp.ProtoMajor == 1 && len(resp.TransferEncoding) == 0
}

// recent reports whether the Last-Modified date is too close to the time of the answer (its Date, else the clock) to
// tell two writes apart.
func recent(resp *http.Response, modified time.Time) bool {
	now := clock.Now()

	served, err := http.ParseTime(resp.Header.Get("Date"))
	if err == nil {
		now = served
	}

	return now.Sub(modified) < weakModified
}
