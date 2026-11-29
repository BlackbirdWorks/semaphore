package manifestreader_test

import (
	"crypto/tls"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/manifestreader"
)

const (
	canaryURLSecret = "url-pass-CANARY"
	msgNotToken     = "not an HTTP token"
	msgSetByStore   = "is set by the store"
	msgTimeoutBound = "at most 10m0s"
)

// TestHTTPStore_BaseURLRules: https is required; cleartext http is accepted for a loopback host, or when the setting
// allows it; a URL with credentials, a query or a fragment is refused and the message never repeats the URL.
func TestHTTPStore_BaseURLRules(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		base      string
		allow     bool
		wantError bool
	}{
		{name: "https", base: "https://files.example.com/control"},
		{name: "https with a port and a trailing slash", base: "https://files.example.com:8443/a/b/"},
		{name: "http to 127.0.0.1", base: "http://127.0.0.1:8080/c"},
		{name: "http to another loopback address", base: "http://127.9.9.9/c"},
		{name: "http to the IPv6 loopback", base: "http://[::1]:8080/c"},
		{name: "http to localhost", base: "http://localhost:8080/c"},
		{name: "http to LOCALHOST", base: "http://LOCALHOST/c"},
		{name: "http to a host that is not loopback", base: "http://files.example.com/c", wantError: true},
		{name: "http to a private address", base: "http://10.0.0.5/c", wantError: true},
		{
			name:      "http to a name that only starts like localhost",
			base:      "http://localhost.example.com/c",
			wantError: true,
		},
		{name: "http to a host that is not loopback, allowed", base: "http://files.example.com/c", allow: true},
		{name: "credentials", base: "https://user:" + canaryURLSecret + "@files.example.com/c", wantError: true},
		{name: "a user name only", base: "https://" + canaryURLSecret + "@files.example.com/c", wantError: true},
		{name: "a query", base: "https://files.example.com/c?token=" + canaryURLSecret, wantError: true},
		{name: "an empty query", base: "https://files.example.com/c?", wantError: true},
		{name: "a fragment", base: "https://files.example.com/c#" + canaryURLSecret, wantError: true},
		{name: "an empty fragment", base: "https://files.example.com/c#", wantError: true},
		{name: "another scheme", base: "ftp://files.example.com/c", wantError: true},
		{name: "no scheme", base: "files.example.com/c", wantError: true},
		{name: "no host", base: "https:///c", wantError: true},
		{name: "an empty URL", base: "", wantError: true},
		{name: "not a URL", base: "https://[::1", wantError: true},
		{name: "an opaque URL", base: "https:files.example.com", wantError: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store, err := manifestreader.NewHTTPStore(&manifestreader.HTTPStoreConfig{
				BaseURL: tt.base, AllowCleartext: tt.allow, MaxRedirects: -1,
			})
			checkErr := manifestreader.ValidHTTPBaseURL(tt.base, tt.allow)

			if tt.wantError {
				require.ErrorIs(t, err, manifestreader.ErrInvalidConfig)
				require.ErrorIs(t, checkErr, manifestreader.ErrInvalidConfig)
				assert.Nil(t, store)
				assert.NotContains(t, err.Error(), canaryURLSecret, "the message never repeats the URL")

				return
			}

			require.NoError(t, err)
			require.NoError(t, checkErr)
			store.CloseIdleConnections()
		})
	}
}

const canaryHeaderSecret = "Bearer header-CANARY"

func TestHTTPStore_HeaderRules(t *testing.T) {
	t.Parallel()

	tests := []struct {
		headers map[string]string
		name    string
		wantErr string
	}{
		{name: "none", headers: nil},
		{name: "an authorization header", headers: map[string]string{"Authorization": canaryHeaderSecret}},
		{name: "a custom header, any case", headers: map[string]string{"x-api-token": "abc"}},
		{name: "a name that is not a token", headers: map[string]string{"Bad Name": "v"}, wantErr: msgNotToken},
		{name: "an empty name", headers: map[string]string{"": "v"}, wantErr: msgNotToken},
		{name: "a colon in the name", headers: map[string]string{"A:B": "v"}, wantErr: msgNotToken},
		{name: "Host", headers: map[string]string{"host": "evil.example"}, wantErr: "Host is set by the store"},
		{name: "If-None-Match", headers: map[string]string{"If-None-Match": "x"}, wantErr: msgSetByStore},
		{
			name:    "If-Modified-Since",
			headers: map[string]string{"if-modified-since": "x"},
			wantErr: msgSetByStore,
		},
		{
			name:    "Accept-Encoding",
			headers: map[string]string{"Accept-Encoding": "gzip"},
			wantErr: msgSetByStore,
		},
		{name: "Range", headers: map[string]string{"Range": "bytes=0-1"}, wantErr: msgSetByStore},
		{name: "Keep-Alive", headers: map[string]string{"Keep-Alive": "5"}, wantErr: msgSetByStore},
		{name: "Proxy-Connection", headers: map[string]string{"Proxy-Connection": "close"}, wantErr: msgSetByStore},
		{name: "Trailer", headers: map[string]string{"Trailer": "X"}, wantErr: msgSetByStore},
		{name: "Expect", headers: map[string]string{"Expect": "100-continue"}, wantErr: msgSetByStore},
		{
			name:    "a line break in the value",
			headers: map[string]string{"A": canaryHeaderSecret + "\r\nX: y"},
			wantErr: "control character",
		},
		{
			name:    "a NUL in the value",
			headers: map[string]string{"A": canaryHeaderSecret + "\x00"},
			wantErr: "control character",
		},
		{name: "an empty value", headers: map[string]string{"A": ""}, wantErr: "empty"},
		{
			name:    "the same header twice in two cases",
			headers: map[string]string{"X-Token": "a", "x-token": "b"}, wantErr: "is set twice",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store, err := manifestreader.NewHTTPStore(&manifestreader.HTTPStoreConfig{
				BaseURL: "https://files.example.com/c", Headers: tt.headers, MaxRedirects: -1,
			})

			if tt.wantErr == "" {
				require.NoError(t, err)
				store.CloseIdleConnections()

				return
			}

			require.ErrorIs(t, err, manifestreader.ErrHTTPHeader)
			assert.Contains(t, err.Error(), tt.wantErr)
			assert.NotContains(t, err.Error(), "header-CANARY", "the message never repeats a value")
		})
	}
}

func TestHTTPStore_OtherSettingRules(t *testing.T) {
	t.Parallel()

	tests := []struct {
		mod     func(*manifestreader.HTTPStoreConfig)
		name    string
		wantErr string
	}{
		{name: "the default redirects", mod: func(*manifestreader.HTTPStoreConfig) {}},
		{
			name: "no redirects", mod: func(c *manifestreader.HTTPStoreConfig) { c.MaxRedirects = 0 },
		},
		{
			name: "the most redirects",
			mod:  func(c *manifestreader.HTTPStoreConfig) { c.MaxRedirects = manifestreader.MaxHTTPRedirects },
		},
		{
			name:    "more redirects than the bound",
			mod:     func(c *manifestreader.HTTPStoreConfig) { c.MaxRedirects = manifestreader.MaxHTTPRedirects + 1 },
			wantErr: "at most 10 redirects",
		},
		{
			name: "the longest timeout",
			mod:  func(c *manifestreader.HTTPStoreConfig) { c.RequestTimeout = manifestreader.MaxHTTPTimeout },
		},
		{
			name:    "a timeout above the bound",
			mod:     func(c *manifestreader.HTTPStoreConfig) { c.RequestTimeout = manifestreader.MaxHTTPTimeout + 1 },
			wantErr: msgTimeoutBound,
		},
		{
			name:    "a negative connect timeout",
			mod:     func(c *manifestreader.HTTPStoreConfig) { c.ConnectTimeout = -time.Second },
			wantErr: "not negative",
		},
		{
			name:    "a header timeout above the bound",
			mod:     func(c *manifestreader.HTTPStoreConfig) { c.HeaderTimeout = 2 * manifestreader.MaxHTTPTimeout },
			wantErr: msgTimeoutBound,
		},
		{
			name:    "a Retry-After bound above the bound",
			mod:     func(c *manifestreader.HTTPStoreConfig) { c.MaxRetryAfter = 2 * manifestreader.MaxHTTPTimeout },
			wantErr: msgTimeoutBound,
		},
		{
			name:    "a CA bundle that holds no certificate",
			mod:     func(c *manifestreader.HTTPStoreConfig) { c.CABundlePEM = []byte("not a certificate") },
			wantErr: "holds no certificate",
		},
		{
			name: "a minimum below TLS 1.2 is raised to it",
			mod:  func(c *manifestreader.HTTPStoreConfig) { c.MinTLSVersion = tls.VersionTLS10 },
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg := &manifestreader.HTTPStoreConfig{BaseURL: "https://files.example.com/c", MaxRedirects: -1}
			tt.mod(cfg)

			store, err := manifestreader.NewHTTPStore(cfg)

			if tt.wantErr == "" {
				require.NoError(t, err)
				store.CloseIdleConnections()

				return
			}

			require.ErrorIs(t, err, manifestreader.ErrInvalidConfig)
			assert.Contains(t, err.Error(), tt.wantErr)
		})
	}
}

// TestHTTPStore_NeverPrintsAHeaderOrACredential: no formatting verb of the store shows a header value, and the
// address it shows is the one that was configured.
func TestHTTPStore_NeverPrintsAHeaderOrACredential(t *testing.T) {
	t.Parallel()

	store := storeOn(t, "https://files.example.com/control/", func(c *manifestreader.HTTPStoreConfig) {
		c.Headers = map[string]string{"Authorization": canaryHeaderSecret}
	})

	for _, verb := range []string{"%v", verbPlus, verbSharp, "%s", "%q", "%x"} {
		out := fmt.Sprintf(verb, store)

		assert.NotContains(t, out, "CANARY", verb)
	}

	assert.Equal(t, "HTTPStore{https://files.example.com/control}", fmt.Sprintf("%v", store))
	assert.Equal(t, "HTTPStore{https://files.example.com/control}", fmt.Sprintf(verbPlus, store))
	assert.NotContains(t, fmt.Sprintf(verbSharp, store), "Authorization")
}
