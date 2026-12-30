package storekit

import (
	"errors"
	"fmt"
	"math"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/pkgs/urlredact"
)

// Limits and defaults of the settings of the HTTP stores.
const (
	// DefaultHTTPMaxRedirects is the number of redirects an http store follows when the setting is left out.
	DefaultHTTPMaxRedirects = 3
	// MaxHTTPRedirects is the largest number of redirects that can be set.
	MaxHTTPRedirects = 10
	// MaxHTTPTimeout is the largest value of any of the timeouts of an http store.
	MaxHTTPTimeout = 10 * time.Minute

	// DefaultHTTPConnectTimeout bounds the dial, and the TLS handshake on its own.
	DefaultHTTPConnectTimeout = 10 * time.Second
	// DefaultHTTPHeaderTimeout bounds the wait for the response headers after the request was written.
	DefaultHTTPHeaderTimeout = 20 * time.Second
	// DefaultHTTPRequestTimeout bounds one Get from the dial to the last byte of the body.
	DefaultHTTPRequestTimeout = 30 * time.Second

	// UserAgent is the User-Agent the HTTP side of the stores sends.
	UserAgent = "semaphore-relay"
	// IdleTimeout is how long an idle connection of a store stays open.
	IdleTimeout = 90 * time.Second
	// MaxIdle is the number of idle connections a store keeps.
	MaxIdle = 4
	// MaxHeaderBytes bounds the response headers: the answer of a static host has a few hundred bytes of them.
	MaxHeaderBytes = 64 << 10

	// SchemeHTTP and SchemeHTTPS are the two schemes of a store address.
	SchemeHTTP  = "http"
	SchemeHTTPS = "https"
)

// Causes of the HTTP side of the stores (the HTTP store and the two cloud stores, which send their requests the same
// way). They are for [errors.Is]; the reader reports only the reason.
var (
	// ErrHTTPRedirectRefused is the cause of a redirect that the store does not follow: to another origin, to a lower
	// scheme, to an address with credentials, or past the limit.
	ErrHTTPRedirectRefused = errors.New("objectstore: http redirect refused")
	// ErrHTTPCleartextRefused is the cause of a connection that a cleartext store was about to open to an address that
	// is not a loopback address: the address that the host name resolved to is checked when the connection is made.
	ErrHTTPCleartextRefused = errors.New("objectstore: http cleartext connection refused")
	// ErrHTTPHeader is the cause of a header that cannot be configured. It never names a value.
	ErrHTTPHeader = errors.New("objectstore: invalid http header")
)

// LoopbackOnly is the Control of the dialer of a cleartext store: only a loopback address is connected to.
func LoopbackOnly(_, address string, _ syscall.RawConn) error {
	host, _, err := net.SplitHostPort(address)
	if err == nil {
		addr, parseErr := netip.ParseAddr(host)
		if parseErr == nil && addr.Unmap().IsLoopback() {
			return nil
		}
	}

	return ErrHTTPCleartextRefused
}

// ValidHTTPBaseURL reports why the base URL is not accepted, or nil. It is the check of the constructor of the HTTP
// store, for the
// validation of a configuration file.
func ValidHTTPBaseURL(raw string, allowCleartext bool) error {
	_, err := ParseBaseURL(raw, allowCleartext)

	return err
}

// ParseBaseURL parses the base URL of an HTTP store and applies the rules of [ValidHTTPBaseURL]; it returns the URL.
func ParseBaseURL(raw string, allowCleartext bool) (*url.URL, error) {
	base, err := url.Parse(raw)
	if err != nil || base.Hostname() == "" || base.Opaque != "" {
		return nil, fmt.Errorf("%w: expected an absolute http or https URL", objectstore.ErrInvalidConfig)
	}

	switch {
	case base.User != nil:
		return nil, fmt.Errorf("%w: the URL carries credentials: use the headers setting", objectstore.ErrInvalidConfig)
	case !validPort(base.Port()):
		return nil, fmt.Errorf("%w: the port of the URL is not between 1 and 65535", objectstore.ErrInvalidConfig)
	case base.RawQuery != "" || base.ForceQuery || base.Fragment != "" || strings.Contains(raw, "#"):
		return nil, fmt.Errorf("%w: the URL has a query or a fragment", objectstore.ErrInvalidConfig)
	}

	err = checkScheme(base, allowCleartext)
	if err != nil {
		return nil, err
	}

	return base, nil
}

// validPort reports whether the port of a URL, as the text that follows the colon, is empty or a port number: the
// library of URLs reads any digits, and a port past 65535 is only refused when the store dials.
func validPort(port string) bool {
	if port == "" {
		return true
	}

	number, err := strconv.ParseUint(port, 10, 16)

	return err == nil && number >= 1
}

// checkScheme applies the rule of the scheme: https always, http for a loopback host or when it is allowed.
func checkScheme(base *url.URL, allowCleartext bool) error {
	switch base.Scheme {
	case SchemeHTTPS:
		return nil
	case SchemeHTTP:
		if allowCleartext || isLoopbackHost(base.Hostname()) {
			return nil
		}

		return fmt.Errorf(
			"%w: cleartext http is allowed for a loopback host only: use https",
			objectstore.ErrInvalidConfig,
		)
	}

	return fmt.Errorf("%w: expected an absolute http or https URL", objectstore.ErrInvalidConfig)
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
		case previous.Scheme == SchemeHTTPS && req.URL.Scheme != SchemeHTTPS:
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
	return first.Scheme == SchemeHTTP && effectivePort(first) == "80" &&
		target.Scheme == SchemeHTTPS && effectivePort(target) == "443"
}

// effectivePort is the port of the address, the default of the scheme when it names none.
func effectivePort(u *url.URL) string {
	if port := u.Port(); port != "" {
		return port
	}

	if u.Scheme == SchemeHTTPS {
		return "443"
	}

	return "80"
}

// RetryAfter reads a Retry-After value (seconds, or an HTTP date) as a wait. A value that is neither is no wait. The
// wait is not capped, as GO Feature Flag caps no rate-limit wait; a number too large for a duration is the longest one.
func RetryAfter(value string) time.Duration {
	return RetryAfterAt(value, clock.Now())
}

// RetryAfterAt is [RetryAfter] for a given current time, which only the HTTP date form reads.
func RetryAfterAt(value string, now time.Time) time.Duration {
	value = strings.TrimSpace(value)
	if value == "" {
		return 0
	}

	const longest = int64(math.MaxInt64 / time.Second)

	seconds, err := strconv.ParseInt(value, 10, 64)
	if err == nil {
		if seconds > longest {
			return math.MaxInt64 // checked before the multiplication, which would overflow
		}

		return time.Duration(max(seconds, 0)) * time.Second
	}

	// ParseInt answers ErrRange before it reads past the digits: a text after them is no number
	if errors.Is(err, strconv.ErrRange) && allDigits(strings.TrimLeft(value, "+-")) {
		// a number too large for 64 bits: the longest wait, unless it is a negative one
		if strings.HasPrefix(value, "-") {
			return 0
		}

		return math.MaxInt64
	}

	date, err := http.ParseTime(value)
	if err != nil {
		return 0
	}

	return max(date.Sub(now), 0)
}

func allDigits(value string) bool {
	return strings.IndexFunc(value, func(r rune) bool { return r < '0' || r > '9' }) < 0
}

// TransportFailure maps an error of the client: a refused redirect is final, the rest (network, timeout, TLS,
// cancellation) is retryable. The address is dropped from the cause: the error then holds no part of the request.
func TransportFailure(err error) error {
	// the address is dropped (the cause of the *url.Error is kept), and the URLs in the text of what is kept (a redirect
	// target that the cause quotes) are reduced
	cause := err
	if urlErr, ok := errors.AsType[*url.Error](err); ok {
		cause = urlErr.Err
	}

	cause = urlredact.RedactURLError(cause)

	if errors.Is(err, ErrHTTPRedirectRefused) || errors.Is(err, ErrHTTPCleartextRefused) {
		return &objectstore.FetchError{Err: cause, Reason: objectstore.ReasonDenied}
	}

	return &objectstore.FetchError{Err: cause, Reason: objectstore.ReasonError, Retryable: true}
}
