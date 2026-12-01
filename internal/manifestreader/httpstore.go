package manifestreader

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/blackbirdworks/semaphore/modules/core/clock"
)

// Causes carried by the [*FetchError] of an [HTTPStore], and by the errors of [NewHTTPStore]. They are for
// [errors.Is]; the reader reports only the reason.
var (
	// ErrHTTPKeyRefused is the cause of a key that is not a clean relative slash path (see [ValidFileKey]) or that is
	// longer than [MaxHTTPKeyBytes].
	ErrHTTPKeyRefused = errors.New("manifestreader: http key refused")
	// ErrHTTPRedirectRefused is the cause of a redirect that the store does not follow: to another origin, to a lower
	// scheme, to an address with credentials, or past the limit.
	ErrHTTPRedirectRefused = errors.New("manifestreader: http redirect refused")
	// ErrHTTPCleartextRefused is the cause of a connection that a cleartext store was about to open to an address that
	// is not a loopback address: the address that the host name resolved to is checked when the connection is made.
	ErrHTTPCleartextRefused = errors.New("manifestreader: http cleartext connection refused")
	// ErrHTTPAuth is the cause of a 401 or 403 answer.
	ErrHTTPAuth = errors.New("manifestreader: http access refused")
	// ErrHTTPStatus is the cause of an answer with a status the store does not map to a result of its own.
	ErrHTTPStatus = errors.New("manifestreader: unexpected http status")
	// ErrHTTPEncoding is the cause of an answer with a Content-Encoding other than identity: the store asks for
	// none and never decodes one.
	ErrHTTPEncoding = errors.New("manifestreader: http content encoding refused")
	// ErrHTTPUnboundedBody is the cause of an HTTP/1 answer whose end is marked by nothing but the close of the
	// connection (no Content-Length, not chunked): a body cut short would look complete.
	ErrHTTPUnboundedBody = errors.New("manifestreader: http body is not delimited")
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
	// MaxHTTPTimeout is the largest value of any of the timeouts of an http store.
	MaxHTTPTimeout = 10 * time.Minute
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
	// httpMaxHeaderBytes bounds the response headers: the answer of a static host has a few hundred bytes of them.
	httpMaxHeaderBytes = 64 << 10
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
	schemeHTTP   = "http"
	schemeHTTPS  = "https"
)

// HTTPHeaders are the headers of an [HTTPStore]: their values are secrets, so no formatting, logging or encoding of
// the map shows one. Only the names and the count are printed.
type HTTPHeaders map[string]string

const headersRedacted = "[redacted]"

// Format implements [fmt.Formatter]: every verb prints the count and never a value.
func (h HTTPHeaders) Format(f fmt.State, _ rune) {
	_, _ = f.Write([]byte("HTTPHeaders{" + strconv.Itoa(len(h)) + " " + headersRedacted + "}"))
}

// MarshalJSON implements [json.Marshaler]: a value is never written.
func (HTTPHeaders) MarshalJSON() ([]byte, error) {
	out, err := json.Marshal(headersRedacted)
	if err != nil {
		return nil, fmt.Errorf("headers: %w", err)
	}

	return out, nil
}

// LogValue implements [slog.LogValuer].
func (HTTPHeaders) LogValue() slog.Value { return slog.StringValue(headersRedacted) }

// MarshalYAML implements the Marshaler of gopkg.in/yaml.v3, which writes a map without asking for the other hooks.
func (HTTPHeaders) MarshalYAML() (any, error) { return headersRedacted, nil }

// HTTPStoreConfig is the setting of an [HTTPStore].
type HTTPStoreConfig struct {
	// DialContext opens the connections of the store. Nil means a [net.Dialer] bounded by ConnectTimeout, which also
	// refuses a cleartext connection to an address that is not a loopback one (unless AllowCleartext is set). A
	// function set here replaces that dialer and its checks: it is for a caller that owns the transport, such as a
	// test that runs the store over an in-memory connection.
	DialContext func(ctx context.Context, network, address string) (net.Conn, error) `json:"-" yaml:"-"`
	// Headers are sent with every request, for example Authorization. The values are secrets: the store never
	// prints them, and never sends them to another host.
	Headers HTTPHeaders
	// BaseURL is the address the keys are resolved below: https://host/prefix. No credentials, query or fragment.
	BaseURL string
	// CABundlePEM holds certificate authorities trusted in addition to the system roots.
	CABundlePEM []byte
	// ConnectTimeout bounds the dial, and the TLS handshake on its own. Zero means [DefaultHTTPConnectTimeout]. The
	// timeouts are at most [MaxHTTPTimeout] and not negative.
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

// HTTPStore is an [ObjectStore] over an HTTP server (a static file host, an object store behind a CDN, an internal
// service): a Get of a key is a GET of <BaseURL>/<key>. See docs/concepts/control-plane-http-store.md.
//
// The ETag the reader holds is a tag that remembers the validator it came from: the ETag of the server
// ("etag:..."), the Last-Modified date together with the digest of the body ("lm:...") or the digest of the body
// alone ("sha256:..."). When the key was served from an address other than the one asked for (a redirect), the first
// two tags end with a mark that names that address: a validator is only good for the resource it came from, so a 304
// or a 200 with the same ETag from another address is no proof (the object is read again, without a condition). A
// conditional Get sends If-None-Match for the first, If-Modified-Since for the second and nothing for the third. A
// 304 costs no body. A 200 whose validator equals the one held (a server that ignores conditional requests) is
// answered with [ErrNotModified] too. A 304 counts only for a request that was conditional, and a Last-Modified date
// less than two seconds older than the answer is not used as a validator (the digest of the body alone is), so a
// second write within the same second is seen.
//
// VersionID is not supported: a request for one is answered with [ErrNotFound]. The store holds no state besides
// its connection pool and is safe for concurrent use.
type HTTPStore struct {
	NoLifecycle

	client   *http.Client
	headers  map[string]string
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

	err = checkTimeouts(cfg)
	if err != nil {
		return nil, err
	}

	redirects := cfg.MaxRedirects
	if redirects < 0 {
		redirects = DefaultHTTPMaxRedirects
	}

	if redirects > MaxHTTPRedirects {
		return nil, fmt.Errorf("%w: at most %d redirects", ErrInvalidConfig, MaxHTTPRedirects)
	}

	connect := positiveOr(cfg.ConnectTimeout, DefaultHTTPConnectTimeout)
	dialer := &net.Dialer{Timeout: connect}

	if base.Scheme == schemeHTTP && !cfg.AllowCleartext {
		// the rule holds for the address that is dialled, not only for the host name that was written
		dialer.Control = loopbackOnly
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
		ResponseHeaderTimeout:  positiveOr(cfg.HeaderTimeout, DefaultHTTPHeaderTimeout),
		MaxResponseHeaderBytes: httpMaxHeaderBytes,
		IdleConnTimeout:        httpIdleTimeout,
		MaxIdleConns:           httpMaxIdle,
		MaxIdleConnsPerHost:    httpMaxIdle,
		// the checksums of the manifest cover the bytes as served: nothing is decoded on the way
		DisableCompression: true,
		ForceAttemptHTTP2:  true,
	}

	return &HTTPStore{
		client: &http.Client{
			Transport:     transport,
			Timeout:       positiveOr(cfg.RequestTimeout, DefaultHTTPRequestTimeout),
			CheckRedirect: HTTPRedirectPolicy(redirects),
		},
		headers:  headers,
		base:     strings.TrimRight(base.EscapedPath(), "/"),
		origin:   base.Scheme + "://" + base.Host,
		maxRetry: positiveOr(cfg.MaxRetryAfter, MaxHTTPRetryAfter),
	}, nil
}

// checkTimeouts refuses a negative timeout and one above [MaxHTTPTimeout].
func checkTimeouts(cfg *HTTPStoreConfig) error {
	for _, limit := range []time.Duration{
		cfg.ConnectTimeout, cfg.HeaderTimeout, cfg.RequestTimeout, cfg.MaxRetryAfter,
	} {
		if limit < 0 || limit > MaxHTTPTimeout {
			return fmt.Errorf("%w: a timeout is at most %s and not negative", ErrInvalidConfig, MaxHTTPTimeout)
		}
	}

	return nil
}

// loopbackOnly is the Control of the dialer of a cleartext store: only a loopback address is connected to.
func loopbackOnly(_, address string, _ syscall.RawConn) error {
	host, _, err := net.SplitHostPort(address)
	if err == nil {
		addr, parseErr := netip.ParseAddr(host)
		if parseErr == nil && addr.Unmap().IsLoopback() {
			return nil
		}
	}

	return ErrHTTPCleartextRefused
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
		"If-Match", "If-Unmodified-Since", "If-Range", "Accept-Encoding", "Te", "Upgrade", "Accept", "User-Agent",
		"Keep-Alive", "Proxy-Connection", "Trailer", "Expect":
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

func checkHeaders(in HTTPHeaders) (map[string]string, error) {
	out := make(map[string]string, len(in))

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

// HTTPRedirectPolicy is the redirect policy of an [HTTPStore], for [http.Client.CheckRedirect]. The principle: the
// headers and the request never reach an origin (scheme, host, port) other than the configured one. A redirect is
// followed only when its target has the origin of the configured request, with one exception: the upgrade of an http
// request on port 80 to https on port 443 of the same host. Besides that, at most limit redirects are followed, never
// one back from https to http (also in a chain), and never one to an address with credentials. A path on the same
// origin is followed even when it leaves the base path: the server that received the headers decides its own paths.
// The store does not rely on the standard client for any of this: the client strips only Authorization, cookies and
// the like on a change of domain, and keeps every other header.
func HTTPRedirectPolicy(limit int) func(*http.Request, []*http.Request) error {
	return func(req *http.Request, via []*http.Request) error {
		first := via[0].URL
		previous := via[len(via)-1].URL

		switch {
		case len(via) > limit:
			return fmt.Errorf("%w: more than %d redirects", ErrHTTPRedirectRefused, limit)
		case req.URL.User != nil:
			return fmt.Errorf("%w: to an address with credentials", ErrHTTPRedirectRefused)
		case previous.Scheme == schemeHTTPS && req.URL.Scheme != schemeHTTPS:
			return fmt.Errorf("%w: to a lower scheme", ErrHTTPRedirectRefused)
		case !strings.EqualFold(req.URL.Hostname(), first.Hostname()):
			return fmt.Errorf("%w: to another host", ErrHTTPRedirectRefused)
		case !sameOrigin(first, req.URL) && !isUpgrade(first, req.URL):
			return fmt.Errorf("%w: to another origin", ErrHTTPRedirectRefused)
		}

		return nil
	}
}

// sameOrigin compares scheme and port (the host is compared by the caller); a default port equals its explicit form.
func sameOrigin(first, target *url.URL) bool {
	return target.Scheme == first.Scheme && effectivePort(target) == effectivePort(first)
}

// isUpgrade is the one change of origin that is followed: http on port 80 to https on port 443 (same host).
func isUpgrade(first, target *url.URL) bool {
	return first.Scheme == schemeHTTP && effectivePort(first) == "80" &&
		target.Scheme == schemeHTTPS && effectivePort(target) == "443"
}

// effectivePort is the port of the address, the default of the scheme when it names none.
func effectivePort(u *url.URL) string {
	if port := u.Port(); port != "" {
		return port
	}

	if u.Scheme == schemeHTTPS {
		return "443"
	}

	return "80"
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

	obj, err := s.fetch(httpReq, req.ETag, max(req.Limit, 0))
	if errors.Is(err, errValidatorMoved) {
		// the answer came from another address than the validator did: ask again, without a condition
		obj, err = s.fetch(httpReq, "", max(req.Limit, 0))
	}

	return obj, err
}

// errValidatorMoved says that a 304 came from another address than the one the held validator was recorded for.
var errValidatorMoved = errors.New("the validator belongs to another address")

// fetch sends the request, conditional on the held tag, and maps the answer.
func (s *HTTPStore) fetch(httpReq *http.Request, held string, limit int64) (Object, error) {
	httpReq = httpReq.Clone(httpReq.Context())
	conditional := setValidator(httpReq, held)

	resp, err := s.client.Do(httpReq)
	if err != nil {
		return Object{}, transportFailure(err)
	}

	defer func() { _ = resp.Body.Close() }()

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
func (s *HTTPStore) keyURL(key string) string {
	parts := strings.Split(key, "/")
	for i, part := range parts {
		parts[i] = url.PathEscape(part)
	}

	return s.origin + s.base + "/" + strings.Join(parts, "/")
}

// setValidator makes the request conditional from the tag the reader holds, and reports whether it did. A tag the
// store does not know (a digest, or one of another store) makes no condition.
func setValidator(req *http.Request, tag string) bool {
	tag, _ = splitTag(tag)

	switch {
	case strings.HasPrefix(tag, tagETag):
		if CheckHTTPHeaderValue(tag[len(tagETag):]) == nil {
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

// answer maps the response to the results of [ObjectStore].
func (s *HTTPStore) answer(
	resp *http.Response, mark, held string, conditional bool, limit int64,
) (Object, error) {
	status := resp.StatusCode
	wait := retryAfter(resp.Header.Get("Retry-After"), s.maxRetry)

	switch {
	case status == http.StatusOK:
		return readOK(resp, mark, held, limit)
	case status == http.StatusNotModified && conditional:
		// only for a request that asked for it: a 304 to an unconditional request proves nothing, and a 304 that
		// names another ETag than the one sent says that the held object is not the current one
		if contradicts(resp.Header.Get("ETag"), held) {
			return Object{}, &FetchError{Err: statusError(status), Reason: ReasonError}
		}

		// the validator was recorded for another address: the 304 says nothing about the object of this one
		if _, heldMark := splitTag(held); heldMark != mark {
			return Object{}, errValidatorMoved
		}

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

// contradicts reports a 304 whose ETag differs (weak comparison) from the ETag the request carried.
func contradicts(answered, held string) bool {
	held, _ = splitTag(held)

	answered = strings.TrimSpace(answered)
	if answered == "" || !strings.HasPrefix(held, tagETag) {
		return false
	}

	return strings.TrimPrefix(answered, "W/") != strings.TrimPrefix(held[len(tagETag):], "W/")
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
func readOK(resp *http.Response, mark, held string, limit int64) (Object, error) {
	encoding := strings.TrimSpace(resp.Header.Get("Content-Encoding"))
	if encoding != "" && !strings.EqualFold(encoding, encodingNone) {
		return Object{}, &FetchError{Err: ErrHTTPEncoding, Reason: ReasonDenied}
	}

	serverTag := ""

	if etag := strings.TrimSpace(resp.Header.Get("ETag")); etag != "" {
		serverTag = tagETag + etag + mark

		// a server that ignores If-None-Match: the body is not read
		if held == serverTag {
			return Object{}, ErrNotModified
		}
	}

	if unbounded(resp) {
		return Object{}, &FetchError{Err: ErrHTTPUnboundedBody, Reason: ReasonDenied}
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
		return Object{Bytes: body, ETag: serverTag, Modified: lastModified(resp)}, nil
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
		return Object{}, ErrNotModified
	}

	return Object{Bytes: body, ETag: tag, Modified: lastModified(resp)}, nil
}

// unbounded reports an HTTP/1 answer whose body only the close of the connection delimits: a cut cannot be told from
// the end. The manifest has no checksum of its own, and the reader keeps the tag of a manifest it rejected.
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

	if errors.Is(err, strconv.ErrRange) {
		// a number too large for 64 bits: the longest wait, unless it is a negative one
		if strings.HasPrefix(value, "-") {
			return 0
		}

		return bound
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

	if errors.Is(err, ErrHTTPRedirectRefused) || errors.Is(err, ErrHTTPCleartextRefused) {
		return &FetchError{Err: cause, Reason: ReasonDenied}
	}

	return &FetchError{Err: cause, Reason: ReasonError, Retryable: true}
}
