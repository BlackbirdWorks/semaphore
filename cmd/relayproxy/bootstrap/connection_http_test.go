package bootstrap_test

import (
	"crypto/tls"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/manifestreader"
)

const (
	httpDocHead   = "version: 2\nconnections:\n  h:\n    type: http\n"
	httpURLLine   = "    url: \"https://files.example.com/control\"\n"
	httpPathURL   = "connections.h.url"
	httpPathLimit = "connections.h.maxRedirects"
	canaryToken   = "token-CANARY-value"
	// pathManifestKey and pathExporterConn are error paths the tests of other files also name.
	pathManifestKey  = "controlPlane.manifest.key"
	pathExporterConn = "exporters.e.connection"
	envToken         = "TOKEN"
	caPath           = "/etc/ca.pem"
	pemText          = "PEM"
)

func TestHTTPConnection_Validation(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		doc      string
		wantErr  error
		wantPath string
	}{
		{name: "the smallest", doc: httpDocHead + httpURLLine},
		{name: "cleartext to a loopback host", doc: httpDocHead + "    url: \"http://127.0.0.1:8080/c\"\n"},
		{
			name: "cleartext to another host, allowed",
			doc:  httpDocHead + "    url: \"http://files.example.com/c\"\n    allowCleartext: true\n",
		},
		{
			name: "every setting",
			doc: httpDocHead + httpURLLine + "    headers: {Authorization: {fromEnv: TOKEN}, X-Team: {fromFile: /run/team}}\n" +
				"    tls: {caBundleFile: /etc/ca.pem, minVersion: \"1.3\"}\n" +
				"    timeouts: {connect: 2s, responseHeader: 5s, request: 9s}\n    maxRedirects: 0\n",
		},
		{name: "no url", doc: httpDocHead, wantErr: bootstrap.ErrMissingValue, wantPath: httpPathURL},
		{
			name: "a blank url", doc: httpDocHead + "    url: \"  \"\n",
			wantErr: bootstrap.ErrMissingValue, wantPath: httpPathURL,
		},
		{
			name: "cleartext to another host", doc: httpDocHead + "    url: \"http://files.example.com/c\"\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: httpPathURL,
		},
		{
			name:     "credentials in the url",
			doc:      httpDocHead + "    url: \"https://u:" + canaryToken + "@files.example.com/c\"\n",
			wantErr:  bootstrap.ErrInvalidValue,
			wantPath: httpPathURL,
		},
		{
			name: "a query in the url", doc: httpDocHead + "    url: \"https://files.example.com/c?x=1\"\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: httpPathURL,
		},
		{
			name: "another scheme", doc: httpDocHead + "    url: \"ftp://files.example.com/c\"\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: httpPathURL,
		},
		{
			name:     "a header that is not a token",
			doc:      httpDocHead + httpURLLine + "    headers: {\"Bad Name\": {fromEnv: TOKEN}}\n",
			wantErr:  bootstrap.ErrInvalidValue,
			wantPath: "connections.h.headers.Bad Name",
		},
		{
			name:     "a header the store sets itself",
			doc:      httpDocHead + httpURLLine + "    headers: {If-None-Match: {fromEnv: TOKEN}}\n",
			wantErr:  bootstrap.ErrInvalidValue,
			wantPath: "connections.h.headers.If-None-Match",
		},
		{
			name:    "a header written twice in two cases",
			doc:     httpDocHead + httpURLLine + "    headers: {X-A: {fromEnv: A}, x-a: {fromEnv: B}}\n",
			wantErr: bootstrap.ErrDuplicateKey, wantPath: "connections.h.headers.x-a",
		},
		{
			name:     "an inline header secret",
			doc:      httpDocHead + httpURLLine + "    headers: {Authorization: " + canaryToken + "}\n",
			wantErr:  bootstrap.ErrInlineSecret,
			wantPath: "connections.h.headers.Authorization",
		},
		{
			name:    "a header secret from a bad variable name",
			doc:     httpDocHead + httpURLLine + "    headers: {Authorization: {fromEnv: \"not a name\"}}\n",
			wantErr: bootstrap.ErrInvalidSecret, wantPath: "connections.h.headers.Authorization.fromEnv",
		},
		{
			name:     "a TLS version that does not exist",
			doc:      httpDocHead + httpURLLine + "    tls: {minVersion: \"1.1\"}\n",
			wantErr:  bootstrap.ErrInvalidValue,
			wantPath: "connections.h.tls.minVersion",
		},
		{
			name: "too many redirects", doc: httpDocHead + httpURLLine + "    maxRedirects: 11\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: httpPathLimit,
		},
		{
			name: "a negative number of redirects", doc: httpDocHead + httpURLLine + "    maxRedirects: -1\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: httpPathLimit,
		},
		{
			name:    "a connect timeout above the request timeout",
			doc:     httpDocHead + httpURLLine + "    timeouts: {connect: 10s, request: 5s}\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: "connections.h.timeouts.connect",
		},
		{
			name:    "a header timeout above the request timeout",
			doc:     httpDocHead + httpURLLine + "    timeouts: {responseHeader: 40s, request: 30s}\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: "connections.h.timeouts.responseHeader",
		},
		{
			name:    "a request timeout above the bound",
			doc:     httpDocHead + httpURLLine + "    timeouts: {request: 11m}\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: "connections.h.timeouts.request",
		},
		{
			name:    "a zero timeout",
			doc:     httpDocHead + httpURLLine + "    timeouts: {connect: 0s}\n",
			wantErr: bootstrap.ErrInvalidDuration, wantPath: "connections.h.timeouts.connect",
		},
		{
			name:    "a timeout that is not a duration",
			doc:     httpDocHead + httpURLLine + "    timeouts: {request: 30}\n",
			wantErr: bootstrap.ErrInvalidDuration, wantPath: "connections.h.timeouts.request",
		},
		{
			name: "an s3 key", doc: httpDocHead + httpURLLine + "    bucket: b\n",
			wantErr: bootstrap.ErrUnknownKey, wantPath: "connections.h.bucket",
		},
		{
			name:     "no way to skip the verification",
			doc:      httpDocHead + httpURLLine + "    tls: {insecureSkipVerify: true}\n",
			wantErr:  bootstrap.ErrUnknownKey,
			wantPath: "connections.h.tls.insecureSkipVerify",
		},
		{
			name: "a control plane on it",
			doc:  httpDocHead + httpURLLine + "controlPlane: {connection: h, manifest: {key: manifests/stable.yaml}}\n",
		},
		{
			name:    "a manifest key that leaves the url",
			doc:     httpDocHead + httpURLLine + "controlPlane: {connection: h, manifest: {key: ../stable.yaml}}\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: pathManifestKey,
		},
		{
			name: "a manifest key that is too long",
			doc: httpDocHead + httpURLLine + "controlPlane: {connection: h, manifest: {key: " + fmt.Sprintf(
				"%01025d",
				0,
			) + "}}\n",
			wantErr:  bootstrap.ErrInvalidValue,
			wantPath: pathManifestKey,
		},
		{
			name:    "an s3 exporter on it",
			doc:     httpDocHead + httpURLLine + "exporters: {e: {kind: s3, connection: h}}\n",
			wantErr: bootstrap.ErrWrongConnectionType, wantPath: pathExporterConn,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg, err := bootstrap.Parse([]byte(tt.doc), nil, bootstrap.LoadOptions{})

			if tt.wantErr == nil {
				require.NoError(t, err)
				assert.Equal(t, bootstrap.TypeHTTP, cfg.Connections["h"].Type())

				return
			}

			require.ErrorIs(t, err, tt.wantErr)

			var perr *bootstrap.Error

			require.ErrorAs(t, err, &perr)
			assert.Equal(t, tt.wantPath, perr.Path)
			assert.NotContains(t, err.Error(), "CANARY", "no message repeats a value")
		})
	}
}

func TestHTTPConnection_Defaults(t *testing.T) {
	t.Parallel()

	cfg, err := bootstrap.Parse([]byte(httpDocHead+httpURLLine), nil, bootstrap.LoadOptions{})
	require.NoError(t, err)

	conn := cfg.Connections["h"].HTTP
	require.NotNil(t, conn)

	assert.Equal(t, "https://files.example.com/control", conn.URL)
	assert.False(t, conn.AllowCleartext)
	assert.Equal(t, bootstrap.TLSVersion12, conn.TLS.MinVersion)
	assert.Empty(t, conn.TLS.CABundleFile)
	assert.Equal(t, 10*time.Second, time.Duration(*conn.Timeouts.Connect))
	assert.Equal(t, 20*time.Second, time.Duration(*conn.Timeouts.ResponseHeader))
	assert.Equal(t, 30*time.Second, time.Duration(*conn.Timeouts.Request))
	assert.Equal(t, 3, *conn.MaxRedirects)
	assert.Empty(t, conn.Headers)

	assert.Equal(t, manifestreader.DefaultHTTPConnectTimeout, time.Duration(*conn.Timeouts.Connect))
	assert.Equal(t, manifestreader.DefaultHTTPHeaderTimeout, time.Duration(*conn.Timeouts.ResponseHeader))
	assert.Equal(t, manifestreader.DefaultHTTPRequestTimeout, time.Duration(*conn.Timeouts.Request))
	assert.Equal(t, manifestreader.DefaultHTTPMaxRedirects, *conn.MaxRedirects)
}

// TestHTTPConnection_StoreConfig: the secrets are read where the file says, the CA bundle through the injected file
// reader, and every setting reaches the store.
func TestHTTPConnection_StoreConfig(t *testing.T) {
	t.Parallel()

	const doc = httpDocHead + httpURLLine + `    allowCleartext: false
    headers: {Authorization: {fromEnv: TOKEN}, X-Team: {fromFile: /run/team}}
    tls: {caBundleFile: /etc/ca.pem, minVersion: "1.3"}
    timeouts: {connect: 2s, responseHeader: 5s, request: 9s}
    maxRedirects: 5
`

	opts := options(
		envMap{envToken: "Bearer " + canaryToken},
		fileMap{"/run/team": "blue\n", caPath: pemText},
		false,
	)

	cfg, err := bootstrap.Parse([]byte(doc), nil, opts)
	require.NoError(t, err)

	got, err := bootstrap.HTTPStoreConfig(cfg.Connections["h"].HTTP, opts)
	require.NoError(t, err)

	assert.Equal(t, &manifestreader.HTTPStoreConfig{
		BaseURL:     "https://files.example.com/control",
		Headers:     map[string]string{"Authorization": "Bearer " + canaryToken, "X-Team": "blue"},
		CABundlePEM: []byte(pemText), MinTLSVersion: tls.VersionTLS13,
		ConnectTimeout: 2 * time.Second, HeaderTimeout: 5 * time.Second, RequestTimeout: 9 * time.Second,
		MaxRedirects: 5,
	}, got)
}

const caBundleKey = "tls.caBundleFile"

func TestHTTPConnection_StoreConfigFailures(t *testing.T) {
	t.Parallel()

	const doc = httpDocHead + httpURLLine + "    headers: {Authorization: {fromEnv: TOKEN}}\n" +
		"    tls: {caBundleFile: /etc/ca.pem}\n"

	tests := []struct {
		name        string
		opts        bootstrap.LoadOptions
		wantErr     error
		wantContain string
	}{
		{
			name: "a variable that is not set", opts: options(envMap{}, fileMap{caPath: pemText}, false),
			wantErr: bootstrap.ErrSecretUnresolved, wantContain: "headers.Authorization",
		},
		{
			name: "a bundle that cannot be read", opts: options(envMap{envToken: canaryToken}, fileMap{}, false),
			wantContain: caBundleKey,
		},
		{
			name: "an empty bundle", opts: options(envMap{envToken: "x"}, fileMap{caPath: ""}, false),
			wantErr: manifestreader.ErrInvalidConfig, wantContain: caBundleKey,
		},
		{
			name: "a bundle of blanks", opts: options(envMap{envToken: "x"}, fileMap{caPath: " \n"}, false),
			wantErr: manifestreader.ErrInvalidConfig, wantContain: caBundleKey,
		},
		{
			name: "no file reader", opts: bootstrap.LoadOptions{LookupEnv: envMap{envToken: canaryToken}.lookup},
			wantErr: bootstrap.ErrNoReader, wantContain: caBundleKey,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg, err := bootstrap.Parse(
				[]byte(doc),
				nil,
				options(envMap{envToken: "x"}, fileMap{caPath: pemText}, false),
			)
			require.NoError(t, err)

			store, err := bootstrap.NewHTTPStore(cfg.Connections["h"].HTTP, tt.opts)

			require.Error(t, err)
			assert.Nil(t, store)
			assert.Contains(t, err.Error(), tt.wantContain)
			assert.NotContains(t, err.Error(), "CANARY")

			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
			}
		})
	}

	t.Run("a bundle with no certificate is refused when the store is built", func(t *testing.T) {
		t.Parallel()

		opts := options(envMap{envToken: "x"}, fileMap{caPath: "not pem"}, false)

		cfg, err := bootstrap.Parse([]byte(doc), nil, opts)
		require.NoError(t, err)

		_, err = bootstrap.NewHTTPStore(cfg.Connections["h"].HTTP, opts)

		require.ErrorIs(t, err, manifestreader.ErrInvalidConfig)
	})
}

// TestHTTPConnection_DumpsShowReferencesOnly: a header is a reference in every printed or encoded form, and an inline
// one (allowed in a test) is the marker.
func TestHTTPConnection_DumpsShowReferencesOnly(t *testing.T) {
	t.Parallel()

	const doc = httpDocHead + httpURLLine +
		"    headers: {Authorization: {fromEnv: TOKEN}, X-Inline: " + canaryToken + "}\n"

	opts := options(envMap{envToken: canaryToken}, nil, true)

	cfg, err := bootstrap.Parse([]byte(doc), nil, opts)
	require.NoError(t, err)

	asJSON, err := json.Marshal(cfg)
	require.NoError(t, err)

	asYAML, err := yaml.Marshal(cfg)
	require.NoError(t, err)

	for name, out := range map[string]string{
		"as json": string(asJSON), "as yaml": string(asYAML), "%v": fmt.Sprintf("%v", cfg.Connections["h"].HTTP.Headers),
		"%+v": fmt.Sprintf("%+v", cfg.Connections["h"]), "%#v": fmt.Sprintf("%#v", cfg.Connections["h"].HTTP.Headers),
	} {
		assert.NotContains(t, out, "CANARY", name)
	}

	assert.Contains(t, string(asJSON), `"fromEnv":"TOKEN"`)
}
