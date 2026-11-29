package manifestreader

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/blackbirdworks/semaphore/modules/core/clock"
)

// Causes carried by the [*FetchError] of an [HTTPStore], and by the errors of [NewHTTPStore]. They are for
// [errors.Is]; the reader reports only the reason.
var (
	// ErrHTTPKeyRefused is the cause of a key that is not a clean relative slash path (see [ValidFileKey]) or that is
	// longer than [MaxHTTPKeyBytes].
	ErrHTTPKeyRefused = errors.New("manifestreader: http key refused")
	// ErrHTTPRedirectRefused is the cause of a redirect that the store does not follow: to another host, to a lower
	// scheme, to an address with credentials, or past the limit.
	ErrHTTPRedirectRefused = errors.New("manifestreader: http redirect refused")
	// ErrHTTPAuth is the cause of a 401 or 403 answer.
	ErrHTTPAuth = errors.New("manifestreader: http access refused")
	// ErrHTTPStatus is the cause of an answer with a status the store does not map to a result of its own.
	ErrHTTPStatus = errors.New("manifestreader: unexpected http status")
	// ErrHTTPEncoding is the cause of an answer with a Content-Encoding other than identity: the store asks for
	// none and never decodes one.
	ErrHTTPEncoding = errors.New("manifestreader: http content encoding refused")
	// ErrHTTPHeader is the cause of a header that cannot be configured. It never names a value.
	ErrHTTPHeader = errors.New("manifestreader: invalid http header")
)

const (
	// MaxHTTPKeyBytes is the longest key of an http store.
	MaxHTTPKeyBytes = 1024
	// DefaultHTTPMaxRedirects is the number of redirects an http store follows when the setting is left out.
	DefaultHTTPMaxRedirects = 3
	// MaxHTTPRedirects is the largest number of redirects that can be set.
	MaxHTTPRedirects = 10
	// MaxHTTPRetryAfter bounds the Retry-After the store passes on to the reader.
	MaxHTTPRetryAfter = 5 * time.Minute

	// DefaultHTTPConnectTimeout bounds the dial, and the TLS handshake on its own.
	DefaultHTTPConnectTimeout = 10 * time.Second
	// DefaultHTTPHeaderTimeout bounds the wait for the response headers after the request was written.
	DefaultHTTPHeaderTimeout = 20 * time.Second
	// DefaultHTTPRequestTimeout bounds one Get from the dial to the last byte of the body.
	DefaultHTTPRequestTimeout = 30 * time.Second

	httpUserAgent   = "semaphore-manifestreader"
	httpIdleTimeout = 90 * time.Second
	httpMaxIdle     = 4
	redacted        = "[redacted]"
	// The prefixes of the tag the reader holds as the ETag: it remembers which validator it came from.
	tagETag         = "etag:"
	tagLastModified = "lm:"
	tagDigest       = "sha256:"
	tagSeparator    = "|"
	encodingNone    = "identity"
	schemeHTTP      = "http"
	schemeHTTPS     = "https"
)

// HTTPStoreConfig is the setting of an [HTTPStore].
type HTTPStoreConfig struct {
	// Headers are sent with every request, for example Authorization. The values are secrets: the store never
	// prints them, and never sends them to another host.
	Headers map[string]string
	// BaseURL is the address the keys are resolved below: https://host/prefix. No credentials, query or fragment.
	BaseURL string
	// CABundlePEM holds certificate authorities trusted in addition to the system roots.
	CABundlePEM []byte
	// ConnectTimeout bounds the dial, and the TLS handshake on its own. Zero means [DefaultHTTPConnectTimeout].
	ConnectTimeout time.Duration
	// HeaderTimeout bounds the wait for the response headers. Zero means [DefaultHTTPHeaderTimeout].
	HeaderTimeout time.Duration
	// RequestTimeout bounds one Get, body included. Zero means [DefaultHTTPRequestTimeout].
	RequestTimeout time.Duration
	// MaxRetryAfter bounds the Retry-After that is passed on. Zero means [MaxHTTPRetryAfter].
	MaxRetryAfter time.Duration
	// MaxRedirects is the number of redirects followed: zero follows none. A negative value means
	// [DefaultHTTPMaxRedirects].
	MaxRedirects int
	// MinTLSVersion is a tls.Version constant. Zero, and anything below TLS 1.2, mean TLS 1.2.
	MinTLSVersion uint16
	// AllowCleartext lets the store use http:// for a host that is not a loopback address.
	AllowCleartext bool
}

// headerSet holds the header values, which are secrets: it prints a marker with every verb.
type headerSet map[string]string

func (headerSet) String() string   { return redacted }
func (headerSet) GoString() string { return redacted }

// Format implements [fmt.Formatter] so that no verb prints a value.
func (headerSet) Format(f fmt.State, _ rune) { _, _ = f.Write([]byte(redacted)) }

// HTTPStore is an [ObjectStore] over an HTTP server (a static file host, an object store behind a CDN, an internal
// service): a Get of a key is a GET of <BaseURL>/<key>. See docs/concepts/control-plane-http-store.md.
//
// The ETag the reader holds is a tag that remembers the validator it came from: the ETag of the server
// ("etag:..."), the Last-Modified date together with the digest of the body ("lm:...") or the digest of the body
// alone ("sha256:..."). A conditional Get sends If-None-Match for the first, If-Modified-Since for the second and
// nothing for the third. A 304 costs no body. A 200 whose validator equals the one held (a server that ignores
// conditional requests) is answered with [ErrNotModified] too.
//
// VersionID is not supported: a request for one is answered with [ErrNotFound]. The store holds no state besides
// its connection pool and is safe for concurrent use.
type HTTPStore struct {
	client   *http.Client
	headers  headerSet
	base     string
	origin   string
	maxRetry time.Duration
}

var _ ObjectStore = (*HTTPStore)(nil)

// NewHTTPStore checks the setting and returns the store. A cleartext address is accepted only for a loopback host,
// or when [HTTPStoreConfig.AllowCleartext] is set.
func NewHTTPStore(cfg *HTTPStoreConfig) (*HTTPStore, error) {
	base, err := parseBaseURL(cfg.BaseURL, cfg.AllowCleartext)
	if err != nil {
		return nil, err
	}

	headers, err := checkHeaders(cfg.Headers)
	if err != nil {
		return nil, err
	}

	tlsCfg := &tls.Config{MinVersion: max(cfg.MinTLSVersion, tls.VersionTLS12)}

	if len(cfg.CABundlePEM) > 0 {
		pool, poolErr := x509.SystemCertPool()
		if poolErr != nil || pool == nil {
			pool = x509.NewCertPool()
		}

		if !pool.AppendCertsFromPEM(cfg.CABundlePEM) {
			return nil, fmt.Errorf("%w: the CA bundle holds no certificate", ErrInvalidConfig)
		}

		tlsCfg.RootCAs = pool
	}

	redirects := cfg.MaxRedirects
	if redirects < 0 {
		redirects = DefaultHTTPMaxRedirects
	}

	if redirects > MaxHTTPRedirects {
		return nil, fmt.Errorf("%w: at most %d redirects", ErrInvalidConfig, MaxHTTPRedirects)
	}

	connect := positiveOr(cfg.ConnectTimeout, DefaultHTTPConnectTimeout)

	// no Proxy: the store talks to the address it is given, like the clients of the connection factory
	transport := &http.Transport{
		TLSClientConfig:       tlsCfg,
		DialContext:           (&net.Dialer{Timeout: connect}).DialContext,
		TLSHandshakeTimeout:   connect,
		ResponseHeaderTimeout: positiveOr(cfg.HeaderTimeout, DefaultHTTPHeaderTimeout),
		IdleConnTimeout:       httpIdleTimeout,
		MaxIdleConns:          httpMaxIdle,
		MaxIdleConnsPerHost:   httpMaxIdle,
		// the checksums of the manifest cover the bytes as served: nothing is decoded on the way
		DisableCompression: true,
		ForceAttemptHTTP2:  true,
	}

	return &HTTPStore{
		client: &http.Client{
			Transport:     transport,
			Timeout:       positiveOr(cfg.RequestTimeout, DefaultHTTPRequestTimeout),
			CheckRedirect: followSameHost(redirects),
		},
		headers:  headers,
		base:     strings.TrimRight(base.EscapedPath(), "/"),
		origin:   base.Scheme + "://" + base.Host,
		maxRetry: positiveOr(cfg.MaxRetryAfter, MaxHTTPRetryAfter),
	}, nil
}

func positiveOr(value, fallback time.Duration) time.Duration {
	if value > 0 {
		return value
	}

	return fallback
}

// Format implements [fmt.Formatter]: the store prints its origin and base path, never a header.
func (s *HTTPStore) Format(f fmt.State, _ rune) {
	_, _ = f.Write([]byte("HTTPStore{" + s.origin + s.base + "}"))
}

// CloseIdleConnections closes the idle connections of the pool.
func (s *HTTPStore) CloseIdleConnections() { s.client.CloseIdleConnections() }

// ValidHTTPBaseURL reports why the base URL is not accepted, or nil. It is the check of [NewHTTPStore], for the
// validation of a configuration file.
func ValidHTTPBaseURL(raw string, allowCleartext bool) error {
	_, err := parseBaseURL(raw, allowCleartext)

	return err
}

func parseBaseURL(raw string, allowCleartext bool) (*url.URL, error) {
	base, err := url.Parse(raw)
	if err != nil || base.Hostname() == "" || base.Opaque != "" {
		return nil, fmt.Errorf("%w: expected an absolute http or https URL", ErrInvalidConfig)
	}

	switch {
	case base.User != nil:
		return nil, fmt.Errorf("%w: the URL carries credentials: use the headers setting", ErrInvalidConfig)
	case base.RawQuery != "" || base.ForceQuery || base.Fragment != "" || strings.Contains(raw, "#"):
		return nil, fmt.Errorf("%w: the URL has a query or a fragment", ErrInvalidConfig)
	}

	err = checkScheme(base, allowCleartext)
	if err != nil {
		return nil, err
	}

	return base, nil
}

// checkScheme applies the rule of the scheme: https always, http for a loopback host or when it is allowed.
func checkScheme(base *url.URL, allowCleartext bool) error {
	switch base.Scheme {
	case schemeHTTPS:
		return nil
	case schemeHTTP:
		if allowCleartext || isLoopbackHost(base.Hostname()) {
			return nil
		}

		return fmt.Errorf(
			"%w: cleartext http is allowed for a loopback host only: use https or set allowCleartext", ErrInvalidConfig)
	}

	return fmt.Errorf("%w: expected an absolute http or https URL", ErrInvalidConfig)
}

// isLoopbackHost reports "localhost" and the loopback addresses of both families.
func isLoopbackHost(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}

	addr, err := netip.ParseAddr(host)

	return err == nil && addr.IsLoopback()
}

// reservedHeader reports the headers the store sets itself, or that change what a response means.
func reservedHeader(canonical string) bool {
	switch canonical {
	case "Host", "Content-Length", "Transfer-Encoding", "Connection", "Range", "If-None-Match", "If-Modified-Since",
		"If-Match", "If-Unmodified-Since", "If-Range", "Accept-Encoding", "Te", "Upgrade", "Accept", "User-Agent":
		return true
	}

	return false
}

// CheckHTTPHeaderName reports why a header name cannot be configured, or nil.
func CheckHTTPHeaderName(name string) error {
	if name == "" || strings.ContainsFunc(name, func(r rune) bool { return !isTokenChar(r) }) {
		return fmt.Errorf("%w: the name is not an HTTP token", ErrHTTPHeader)
	}

	if reservedHeader(http.CanonicalHeaderKey(name)) {
		return fmt.Errorf("%w: %s is set by the store", ErrHTTPHeader, http.CanonicalHeaderKey(name))
	}

	return nil
}

// CheckHTTPHeaderValue reports why a value cannot be sent, or nil. The error never holds the value.
func CheckHTTPHeaderValue(value string) error {
	if value == "" || strings.ContainsFunc(value, func(r rune) bool { return r < ' ' && r != '\t' || r == 0x7f }) {
		return fmt.Errorf("%w: the value is empty or has a control character", ErrHTTPHeader)
	}

	return nil
}

func isTokenChar(r rune) bool {
	switch {
	case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9':
		return true
	}

	return strings.ContainsRune("!#$%&'*+-.^_`|~", r)
}

func checkHeaders(in map[string]string) (headerSet, error) {
	out := make(headerSet, len(in))

	for name, value := range in {
		err := CheckHTTPHeaderName(name)
		if err != nil {
			return nil, err
		}

		err = CheckHTTPHeaderValue(value)
		if err != nil {
			return nil, fmt.Errorf("header %s: %w", name, err)
		}

		canonical := http.CanonicalHeaderKey(name)
		if _, dup := out[canonical]; dup {
			return nil, fmt.Errorf("%w: %s is set twice", ErrHTTPHeader, canonical)
		}

		out[canonical] = value
	}

	return out, nil
}

// followSameHost is the redirect policy: at most limit redirects, each to the same host name, never to a lower
// scheme (https to http) and never to an address with credentials. Nothing else is followed, so the headers of the
// configuration only ever reach the host that was configured.
func followSameHost(limit int) func(*http.Request, []*http.Request) error {
	return func(req *http.Request, via []*http.Request) error {
		first := via[0].URL

		switch {
		case len(via) > limit:
			return fmt.Errorf("%w: more than %d redirects", ErrHTTPRedirectRefused, limit)
		case !strings.EqualFold(req.URL.Hostname(), first.Hostname()):
			return fmt.Errorf("%w: to another host", ErrHTTPRedirectRefused)
		case first.Scheme == schemeHTTPS && req.URL.Scheme != schemeHTTPS:
			return fmt.Errorf("%w: to a lower scheme", ErrHTTPRedirectRefused)
		case req.URL.User != nil:
			return fmt.Errorf("%w: to an address with credentials", ErrHTTPRedirectRefused)
		}

		return nil
	}
}

// ValidHTTPKey reports whether key is a clean relative slash path of at most [MaxHTTPKeyBytes] bytes.
func ValidHTTPKey(key string) bool { return len(key) <= MaxHTTPKeyBytes && ValidFileKey(key) }

// Get implements [ObjectStore]. See [HTTPStore] for the rules.
func (s *HTTPStore) Get(ctx context.Context, req GetRequest) (Object, error) {
	err := ctx.Err()
	if err != nil {
		return Object{}, interrupted(err)
	}

	if !ValidHTTPKey(req.Key) {
		return Object{}, &FetchError{Err: ErrHTTPKeyRefused, Reason: ReasonDenied}
	}

	if req.VersionID != "" {
		return Object{}, ErrNotFound
	}

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodGet, s.keyURL(req.Key), http.NoBody)
	if err != nil {
		return Object{}, &FetchError{Err: ErrHTTPKeyRefused, Reason: ReasonDenied}
	}

	for name, value := range s.headers {
		httpReq.Header.Set(name, value)
	}

	httpReq.Header.Set("Accept", "*/*")
	httpReq.Header.Set("Accept-Encoding", encodingNone)
	httpReq.Header.Set("User-Agent", httpUserAgent)
	setValidator(httpReq, req.ETag)

	resp, err := s.client.Do(httpReq)
	if err != nil {
		return Object{}, transportFailure(err)
	}

	defer func() { _ = resp.Body.Close() }()

	return s.answer(resp, req.ETag, max(req.Limit, 0))
}

// keyURL is the address of a key. Every element of the key is escaped as one path segment, so a "%", "?", "#" or
// ";" in a key is data and never a delimiter, and the key cannot leave the base path (a valid key has no "." or ".."
// element and does not start with a slash: see [ValidHTTPKey]).
func (s *HTTPStore) keyURL(key string) string {
	parts := strings.Split(key, "/")
	for i, part := range parts {
		parts[i] = url.PathEscape(part)
	}

	return s.origin + s.base + "/" + strings.Join(parts, "/")
}

// setValidator makes the request conditional from the tag the reader holds. A tag the store does not know (a
// digest, or one of another store) makes no condition.
func setValidator(req *http.Request, tag string) {
	switch {
	case strings.HasPrefix(tag, tagETag):
		if CheckHTTPHeaderValue(tag[len(tagETag):]) == nil {
			req.Header.Set("If-None-Match", tag[len(tagETag):])
		}
	case strings.HasPrefix(tag, tagLastModified):
		date, _, _ := strings.Cut(tag[len(tagLastModified):], tagSeparator)

		_, err := http.ParseTime(date)
		if err == nil {
			req.Header.Set("If-Modified-Since", date)
		}
	}
}

// answer maps the response to the results of [ObjectStore].
func (s *HTTPStore) answer(resp *http.Response, held string, limit int64) (Object, error) {
	status := resp.StatusCode
	wait := retryAfter(resp.Header.Get("Retry-After"), s.maxRetry)

	switch {
	case status == http.StatusOK:
		return readOK(resp, held, limit)
	case status == http.StatusNotModified && held != "":
		return Object{}, ErrNotModified
	case status == http.StatusNotFound, status == http.StatusGone:
		return Object{}, ErrNotFound
	case status == http.StatusUnauthorized, status == http.StatusForbidden:
		return Object{}, &FetchError{Err: ErrHTTPAuth, Reason: ReasonDenied}
	case status == http.StatusTooManyRequests:
		return Object{}, &FetchError{
			Err: statusError(status), Reason: ReasonError, Retryable: true, Throttled: true, RetryAfter: wait,
		}
	case status >= http.StatusInternalServerError, status == http.StatusRequestTimeout:
		return Object{}, &FetchError{Err: statusError(status), Reason: ReasonError, Retryable: true, RetryAfter: wait}
	case status >= http.StatusBadRequest:
		// the other client errors do not pass by themselves
		return Object{}, &FetchError{Err: statusError(status), Reason: ReasonDenied}
	}

	// 1xx, a 2xx that is not the object (206, 204), a 3xx that was not followed, a 304 to an unconditional request
	return Object{}, &FetchError{Err: statusError(status), Reason: ReasonError}
}

func statusError(status int) error { return fmt.Errorf("%w: %d", ErrHTTPStatus, status) }

// readOK reads a 200.
func readOK(resp *http.Response, held string, limit int64) (Object, error) {
	encoding := strings.TrimSpace(resp.Header.Get("Content-Encoding"))
	if encoding != "" && !strings.EqualFold(encoding, encodingNone) {
		return Object{}, &FetchError{Err: ErrHTTPEncoding, Reason: ReasonDenied}
	}

	serverTag := ""

	if etag := strings.TrimSpace(resp.Header.Get("ETag")); etag != "" {
		serverTag = tagETag + etag

		// a server that ignores If-None-Match: the body is not read
		if held == serverTag {
			return Object{}, ErrNotModified
		}
	}

	var length *int64
	if resp.ContentLength >= 0 {
		length = &resp.ContentLength
	}

	body, err := readBody(resp.Body, length, limit)
	if err != nil {
		return Object{}, err
	}

	if serverTag != "" {
		return Object{Bytes: body, ETag: serverTag}, nil
	}

	sum := sha256.Sum256(body)
	tag := tagDigest + hex.EncodeToString(sum[:])

	modified := strings.TrimSpace(resp.Header.Get("Last-Modified"))

	_, parseErr := http.ParseTime(modified)
	if parseErr == nil {
		tag = tagLastModified + modified + tagSeparator + hex.EncodeToString(sum[:])
	}

	// the same date and the same bytes: unchanged, whatever the server did with the condition
	if tag == held {
		return Object{}, ErrNotModified
	}

	return Object{Bytes: body, ETag: tag}, nil
}

// retryAfter reads a Retry-After value (seconds, or an HTTP date) as a wait, at most bound. A value that is neither
// is no wait.
func retryAfter(value string, bound time.Duration) time.Duration {
	value = strings.TrimSpace(value)
	if value == "" {
		return 0
	}

	seconds, err := strconv.ParseInt(value, 10, 64)
	if err == nil {
		// clamped before the multiplication, so that a huge value cannot overflow
		return min(time.Duration(min(max(seconds, 0), int64(bound/time.Second)+1))*time.Second, bound)
	}

	date, err := http.ParseTime(value)
	if err != nil {
		return 0
	}

	return min(max(date.Sub(clock.Now()), 0), bound)
}

// transportFailure maps an error of the client: a refused redirect is final, the rest (network, timeout, TLS,
// cancellation) is retryable. The address is dropped from the cause: the error then holds no part of the request.
func transportFailure(err error) error {
	cause := err
	if urlErr, ok := errors.AsType[*url.Error](err); ok {
		cause = urlErr.Err
	}

	if errors.Is(err, ErrHTTPRedirectRefused) {
		return &FetchError{Err: cause, Reason: ReasonDenied}
	}

	return &FetchError{Err: cause, Reason: ReasonError, Retryable: true}
}
