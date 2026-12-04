package bootstrap

import (
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
)

// HTTPTLS is the TLS setting of an http connection. TLS is on for every https URL; there is no setting that turns
// the verification of the certificate off.
type HTTPTLS struct {
	// CABundleFile is a PEM file of certificate authorities. An http, github, gitlab or bitbucket connection trusts
	// them in addition to the system roots; a kubernetesConfigMap connection trusts them instead of the system roots.
	CABundleFile string `json:"caBundleFile,omitempty" yaml:"caBundleFile,omitempty"`
	// MinVersion is the lowest TLS version the connection accepts: 1.2 (default) or 1.3.
	MinVersion string `json:"minVersion,omitempty" jsonschema:"enum=1.2,enum=1.3,default=1.2" yaml:"minVersion,omitempty"`
}

// HTTPTimeouts are the timeouts of an http connection. Each one bounds one phase; Request bounds the whole Get.
type HTTPTimeouts struct {
	// Connect bounds the dial, and the TLS handshake on its own. Defaults to 10s.
	Connect *Duration `json:"connect,omitempty" yaml:"connect,omitempty"`
	// ResponseHeader bounds the wait for the response headers after the request was sent. Defaults to 20s, at most
	// the request timeout.
	ResponseHeader *Duration `json:"responseHeader,omitempty" yaml:"responseHeader,omitempty"`
	// Request bounds one Get from the dial to the last byte of the body. Defaults to 30s.
	Request *Duration `json:"request,omitempty" yaml:"request,omitempty"`
}

// HTTPClientSection is the client section of the connections that talk HTTP (http, github, gitlab, bitbucket).
type HTTPClientSection struct {
	// Client sets the plain options of the HTTP transport of the connection (maxIdleConns, maxIdleConnsPerHost,
	// maxConnsPerHost, idleConnTimeout, expectContinueTimeout, disableKeepAlives, forceAttemptHTTP2, readBufferSize,
	// writeBufferSize). The decoding is strict and typed; a key that has a setting of its own (timeouts), the proxy,
	// the dialer, TLS and the size limits are refused. See docs/relay-proxy/connection-client-settings.md.
	Client map[string]any `json:"client,omitempty" yaml:"client,omitempty"`
}

// HTTPConnection is a connection of type http: the flag set objects are files below a base URL, read
// with GET and conditional requests.
type HTTPConnection struct {
	RequestLimit      `yaml:",inline"`
	HTTPClientSection `yaml:",inline"`

	TLS      *HTTPTLS      `json:"tls,omitzero"      yaml:"tls,omitempty"`
	Timeouts *HTTPTimeouts `json:"timeouts,omitzero" yaml:"timeouts,omitempty"`
	// Headers are sent with every request, for example Authorization. Each value is a secret reference.
	Headers map[string]Secret `json:"headers,omitempty" yaml:"headers,omitempty"`
	// MaxRedirects is the number of redirects followed, to the configured origin only and never to a lower scheme.
	// Default 3, 0 follows none.
	MaxRedirects *int `json:"maxRedirects,omitempty" jsonschema:"minimum=0,maximum=10" yaml:"maxRedirects,omitempty"`

	Type string `json:"type" jsonschema:"enum=http" yaml:"type"`
	// URL is the base URL: a key is read at <url>/<key>. https, or http for a loopback host (or with
	// allowCleartext). No credentials, query or fragment.
	URL string `json:"url,omitempty" yaml:"url,omitempty"`
	// AllowCleartext lets url be http:// for a host that is not a loopback address. Default false.
	AllowCleartext bool `json:"allowCleartext,omitzero" yaml:"allowCleartext,omitempty"`
}

func (h *HTTPConnection) applyDefaults() {
	if h.TLS == nil {
		h.TLS = &HTTPTLS{}
	}

	if h.TLS.MinVersion == "" {
		h.TLS.MinVersion = TLSVersion12
	}

	h.Timeouts = h.Timeouts.applyDefaults()
	h.MaxRedirects = orDefault(h.MaxRedirects, storekit.DefaultHTTPMaxRedirects)
}

// applyDefaults returns the timeouts with the defaults filled in (a nil receiver gives the defaults).
func (t *HTTPTimeouts) applyDefaults() *HTTPTimeouts {
	if t == nil {
		t = &HTTPTimeouts{}
	}

	t.Connect = orDefault(t.Connect, Duration(storekit.DefaultHTTPConnectTimeout))
	t.ResponseHeader = orDefault(t.ResponseHeader, Duration(storekit.DefaultHTTPHeaderTimeout))
	t.Request = orDefault(t.Request, Duration(storekit.DefaultHTTPRequestTimeout))

	return t
}

// validate checks the connection at the path.
func (h *HTTPConnection) validate(val *validator, path string) {
	h.validateURL(val, path+".url")
	h.validateHeaders(val, path+".headers")

	if h.TLS != nil {
		val.oneOf(path+".tls.minVersion", h.TLS.MinVersion, TLSVersion12, TLSVersion13)
	}

	if h.MaxRedirects != nil && (*h.MaxRedirects < 0 || *h.MaxRedirects > storekit.MaxHTTPRedirects) {
		val.failf(path+".maxRedirects", ErrInvalidValue, "expected an integer between 0 and %d",
			storekit.MaxHTTPRedirects)
	}

	validateHTTPTimeouts(val, path+".timeouts", h.Timeouts)
}

func (h *HTTPConnection) validateURL(val *validator, path string) {
	if strings.TrimSpace(h.URL) == "" {
		val.fail(path, ErrMissingValue)

		return
	}

	err := storekit.ValidHTTPBaseURL(h.URL, h.AllowCleartext)
	if err != nil {
		// the message names the rule, never the URL: it may have been written with credentials
		message := strings.TrimPrefix(err.Error(), objectstore.ErrInvalidConfig.Error()+": ")

		// the setting that lifts the rule exists for this kind only
		if strings.HasSuffix(message, ": use https") {
			message += " or set allowCleartext"
		}

		val.failf(path, ErrInvalidValue, "%s", message)
	}
}

func (h *HTTPConnection) validateHeaders(val *validator, path string) {
	seen := map[string]string{}

	for _, name := range slices.Sorted(maps.Keys(h.Headers)) {
		base := path + "." + name

		err := storekit.CheckHTTPHeaderName(name)

		switch first, dup := seen[strings.ToLower(name)]; {
		case err != nil:
			val.failf(
				base,
				ErrInvalidValue,
				"%s",
				strings.TrimPrefix(err.Error(), storekit.ErrHTTPHeader.Error()+": "),
			)
		case dup:
			val.failf(base, ErrDuplicateKey, "same header as %s", first)
		}

		seen[strings.ToLower(name)] = name

		val.secret(base, h.Headers[name])
	}
}

func validateHTTPTimeouts(val *validator, path string, timeouts *HTTPTimeouts) {
	if timeouts == nil {
		return
	}

	for _, phase := range []struct {
		limit *Duration
		key   string
	}{{timeouts.Connect, keyConnect}, {timeouts.ResponseHeader, "responseHeader"}, {timeouts.Request, "request"}} {
		if phase.limit != nil && time.Duration(*phase.limit) > storekit.MaxHTTPTimeout {
			val.failf(path+"."+phase.key, ErrInvalidValue, "expected at most %s", storekit.MaxHTTPTimeout)
		}
	}

	if timeouts.Request == nil {
		return
	}

	for _, phase := range []struct {
		limit *Duration
		key   string
	}{{timeouts.Connect, keyConnect}, {timeouts.ResponseHeader, "responseHeader"}} {
		if phase.limit != nil && *phase.limit > *timeouts.Request {
			val.failf(path+"."+phase.key, ErrInvalidValue, "expected at most the request timeout")
		}
	}
}
