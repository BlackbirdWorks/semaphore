package bootstrap_test

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/bootstrap"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/storekit"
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

	assert.Equal(t, storekit.DefaultHTTPConnectTimeout, time.Duration(*conn.Timeouts.Connect))
	assert.Equal(t, storekit.DefaultHTTPHeaderTimeout, time.Duration(*conn.Timeouts.ResponseHeader))
	assert.Equal(t, storekit.DefaultHTTPRequestTimeout, time.Duration(*conn.Timeouts.Request))
	assert.Equal(t, storekit.DefaultHTTPMaxRedirects, *conn.MaxRedirects)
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
