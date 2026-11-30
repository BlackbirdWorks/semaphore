package bootstrap

import (
	"bytes"
	"crypto/tls"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/blackbirdworks/semaphore/internal/manifestreader"
)

// HTTPTLS is the TLS setting of an http connection. TLS is on for every https URL; there is no setting that turns
// the verification of the certificate off.
type HTTPTLS struct {
	// CABundleFile is a PEM file of certificate authorities trusted in addition to the system roots.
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

// HTTPConnection is a connection of type http: the objects of the control plane are files below a base URL, read
// with GET and conditional requests.
type HTTPConnection struct {
	TLS      *HTTPTLS      `json:"tls,omitempty"      yaml:"tls,omitempty"`
	Timeouts *HTTPTimeouts `json:"timeouts,omitempty" yaml:"timeouts,omitempty"`
	// Headers are sent with every request, for example Authorization. Each value is a secret reference.
	Headers map[string]Secret `json:"headers,omitempty" yaml:"headers,omitempty"`
	// MaxRedirects is the number of redirects followed, to the configured origin only and never to a lower scheme.
	// Default 3, 0 follows none.
	MaxRedirects *int `json:"maxRedirects,omitempty" jsonschema:"minimum=0,maximum=10" yaml:"maxRedirects,omitempty"`
	// MaxRequestsPerSecond caps the requests the relay makes through this connection, whatever asks for them. A request
	// over the cap is not made and is retried at the next poll. Unset or 0 means no cap.
	MaxRequestsPerSecond *int `json:"maxRequestsPerSecond,omitempty" jsonschema:"minimum=0" yaml:"maxRequestsPerSecond,omitempty"`

	Type string `json:"type" jsonschema:"enum=http" yaml:"type"`
	// URL is the base URL: a key is read at <url>/<key>. https, or http for a loopback host (or with
	// allowCleartext). No credentials, query or fragment.
	URL string `json:"url,omitempty" yaml:"url,omitempty"`
	// AllowCleartext lets url be http:// for a host that is not a loopback address. Default false.
	AllowCleartext bool `json:"allowCleartext,omitempty" yaml:"allowCleartext,omitempty"`
}

func (h *HTTPConnection) applyDefaults() {
	if h.TLS == nil {
		h.TLS = &HTTPTLS{}
	}

	if h.TLS.MinVersion == "" {
		h.TLS.MinVersion = TLSVersion12
	}

	if h.Timeouts == nil {
		h.Timeouts = &HTTPTimeouts{}
	}

	h.Timeouts.Connect = orDefault(h.Timeouts.Connect, Duration(manifestreader.DefaultHTTPConnectTimeout))
	h.Timeouts.ResponseHeader = orDefault(h.Timeouts.ResponseHeader, Duration(manifestreader.DefaultHTTPHeaderTimeout))
	h.Timeouts.Request = orDefault(h.Timeouts.Request, Duration(manifestreader.DefaultHTTPRequestTimeout))
	h.MaxRedirects = orDefault(h.MaxRedirects, manifestreader.DefaultHTTPMaxRedirects)
}

// validate checks the connection at the path.
func (h *HTTPConnection) validate(val *validator, path string) {
	h.validateURL(val, path+".url")
	h.validateHeaders(val, path+".headers")

	if h.TLS != nil {
		val.oneOf(path+".tls.minVersion", h.TLS.MinVersion, TLSVersion12, TLSVersion13)
	}

	if h.MaxRedirects != nil && (*h.MaxRedirects < 0 || *h.MaxRedirects > manifestreader.MaxHTTPRedirects) {
		val.failf(path+".maxRedirects", ErrInvalidValue, "expected an integer between 0 and %d",
			manifestreader.MaxHTTPRedirects)
	}

	h.validateTimeouts(val, path+".timeouts")
}

func (h *HTTPConnection) validateURL(val *validator, path string) {
	if strings.TrimSpace(h.URL) == "" {
		val.fail(path, ErrMissingValue)

		return
	}

	err := manifestreader.ValidHTTPBaseURL(h.URL, h.AllowCleartext)
	if err != nil {
		// the message names the rule, never the URL: it may have been written with credentials
		val.failf(
			path,
			ErrInvalidValue,
			"%s",
			strings.TrimPrefix(err.Error(), manifestreader.ErrInvalidConfig.Error()+": "),
		)
	}
}

func (h *HTTPConnection) validateHeaders(val *validator, path string) {
	seen := map[string]string{}

	for _, name := range slices.Sorted(maps.Keys(h.Headers)) {
		base := path + "." + name

		err := manifestreader.CheckHTTPHeaderName(name)

		switch first, dup := seen[strings.ToLower(name)]; {
		case err != nil:
			val.failf(
				base,
				ErrInvalidValue,
				"%s",
				strings.TrimPrefix(err.Error(), manifestreader.ErrHTTPHeader.Error()+": "),
			)
		case dup:
			val.failf(base, ErrDuplicateKey, "same header as %s", first)
		}

		seen[strings.ToLower(name)] = name

		val.secret(base, h.Headers[name])
	}
}

func (h *HTTPConnection) validateTimeouts(val *validator, path string) {
	timeouts := h.Timeouts
	if timeouts == nil {
		return
	}

	for _, phase := range []struct {
		limit *Duration
		key   string
	}{{timeouts.Connect, keyConnect}, {timeouts.ResponseHeader, "responseHeader"}, {timeouts.Request, "request"}} {
		if phase.limit != nil && time.Duration(*phase.limit) > manifestreader.MaxHTTPTimeout {
			val.failf(path+"."+phase.key, ErrInvalidValue, "expected at most %s", manifestreader.MaxHTTPTimeout)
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

// HTTPStoreConfig turns the connection into the setting of the store, with its secrets resolved and the CA bundle
// read. The error names the setting, never a value.
func HTTPStoreConfig(conn *HTTPConnection, opts LoadOptions) (*manifestreader.HTTPStoreConfig, error) {
	cfg := &manifestreader.HTTPStoreConfig{
		BaseURL: conn.URL, AllowCleartext: conn.AllowCleartext, MaxRedirects: -1,
		Headers: make(map[string]string, len(conn.Headers)),
	}

	for _, name := range slices.Sorted(maps.Keys(conn.Headers)) {
		value, err := conn.Headers[name].Resolve(opts)
		if err != nil {
			return nil, fmt.Errorf("headers.%s: %w", name, err)
		}

		cfg.Headers[name] = value.Reveal()
	}

	if conn.MaxRedirects != nil {
		cfg.MaxRedirects = *conn.MaxRedirects
	}

	if t := conn.Timeouts; t != nil {
		cfg.ConnectTimeout = specDuration(t.Connect)
		cfg.HeaderTimeout = specDuration(t.ResponseHeader)
		cfg.RequestTimeout = specDuration(t.Request)
	}

	if conn.TLS == nil {
		return cfg, nil
	}

	if conn.TLS.MinVersion == TLSVersion13 {
		cfg.MinTLSVersion = tls.VersionTLS13
	}

	if conn.TLS.CABundleFile != "" {
		if opts.ReadFile == nil {
			return nil, fmt.Errorf("tls.caBundleFile: %w", ErrNoReader)
		}

		pem, err := opts.ReadFile(conn.TLS.CABundleFile)
		if err != nil {
			return nil, fmt.Errorf("tls.caBundleFile: %w", err)
		}

		// a file that is named must hold certificates: the store treats no bytes as no bundle, which would fall back
		// to the system roots and fail at the first connection instead
		if len(bytes.TrimSpace(pem)) == 0 {
			return nil, fmt.Errorf("tls.caBundleFile: %w", manifestreader.ErrInvalidConfig)
		}

		cfg.CABundlePEM = pem
	}

	return cfg, nil
}

// NewHTTPStore builds the store of an http connection.
func NewHTTPStore(conn *HTTPConnection, opts LoadOptions) (*manifestreader.HTTPStore, error) {
	cfg, err := HTTPStoreConfig(conn, opts)
	if err != nil {
		return nil, err
	}

	store, err := manifestreader.NewHTTPStore(cfg)
	if err != nil {
		return nil, fmt.Errorf("http store: %w", err)
	}

	return store, nil
}
