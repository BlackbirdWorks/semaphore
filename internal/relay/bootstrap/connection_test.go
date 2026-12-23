package bootstrap_test

import (
	"encoding/json/v2"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/pkgs/cloudtimeout"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

const (
	httpDocHead   = "version: 2\nconnections:\n  h:\n    type: http\n"
	httpURLLine   = "    url: \"https://files.example.com/control\"\n"
	httpPathURL   = "connections.h.url"
	httpPathLimit = "connections.h.maxRedirects"
	// pathExporterConn is an error path the tests of other files also name.
	pathExporterConn = "exporters.e.connection"
	envToken         = "TOKEN"
	caPath           = "/etc/ca.pem"
	pemText          = "PEM"
)

const (
	gcsDocHead = "version: 2\nconnections:\n  g:\n    type: googleStorage\n    bucket: control\n"
	azDocHead  = "version: 2\nconnections:\n  g:\n    type: azureBlobStorage\n    accountName: acct\n" +
		"    container: control\n"
	pathBucket   = "connections.g.bucket"
	pathPrefix   = "connections.g.prefix"
	pathEnd      = "connections.g.endpoint"
	pathTime     = "connections.g.timeouts.request"
	keyCredsJSON = "credentialsJson"
	kindYAML     = "yaml"
	plane        = "flagSets: {sources: [{connection: g}]}\n"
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
			doc:      httpDocHead + "    url: \"https://u:" + canaryToken() + "@files.example.com/c\"\n",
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
			doc:      httpDocHead + httpURLLine + "    headers: {Authorization: " + canaryToken() + "}\n",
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

	doc := httpDocHead + httpURLLine +
		"    headers: {Authorization: {fromEnv: TOKEN}, X-Inline: " + canaryToken() + "}\n"

	opts := options(envMap{envToken: canaryToken()}, nil, true)

	cfg, err := bootstrap.Parse([]byte(doc), nil, opts)
	require.NoError(t, err)

	asJSON, err := json.Marshal(cfg, jsonkit.Wire())
	require.NoError(t, err)

	asYAML, err := yaml.Marshal(cfg)
	require.NoError(t, err)

	for name, out := range map[string]string{
		"as json": string(asJSON), "as yaml": string(asYAML), "%v": fmt.Sprintf("%v", cfg.Connections["h"].HTTP.Headers),
		"%+v": fmt.Sprintf("%+v", cfg.Connections["h"]), fmtGo: fmt.Sprintf(fmtGo, cfg.Connections["h"].HTTP.Headers),
	} {
		assert.NotContains(t, out, "CANARY", name)
	}

	assert.Contains(t, string(asJSON), `"fromEnv":"TOKEN"`)
}

func TestCloudConnection_Validation(t *testing.T) {
	t.Parallel()

	const (
		pathAzAccount   = "connections.g.accountName"
		pathAzContainer = "connections.g.container"
	)

	tests := []struct {
		name     string
		doc      string
		wantType string
		wantErr  error
		wantPath string
	}{
		{name: "gcs, the smallest", doc: gcsDocHead, wantType: bootstrap.TypeGoogleStorage},
		{
			name: "gcs, every setting", wantType: bootstrap.TypeGoogleStorage,
			doc: gcsDocHead + "    prefix: tenant/a\n    endpoint: http://127.0.0.1:4443/storage/v1/\n" +
				"    credentialsJson: {fromFile: /run/key.json}\n    timeouts: {request: 9s}\n",
		},
		{name: "azure, the smallest", doc: azDocHead, wantType: bootstrap.TypeAzureBlobStorage},
		{
			name:     "azure, reserved container $web",
			doc:      "version: 2\nconnections:\n  g:\n    type: azureBlobStorage\n    accountName: acct\n    container: $web\n",
			wantType: bootstrap.TypeAzureBlobStorage,
		},
		{
			name: "azure, every setting", wantType: bootstrap.TypeAzureBlobStorage,
			doc: azDocHead + "    prefix: tenant/a\n    endpoint: https://blob.example.com/acct\n" +
				"    accountKey: {fromEnv: TOKEN}\n    timeouts: {request: 9s}\n",
		},
		{
			name: "gcs, no bucket", doc: "version: 2\nconnections:\n  g:\n    type: googleStorage\n",
			wantErr: bootstrap.ErrMissingValue, wantPath: pathBucket,
		},
		{
			name:     "azure, no account",
			doc:      "version: 2\nconnections:\n  g:\n    type: azureBlobStorage\n    container: c\n",
			wantErr:  bootstrap.ErrMissingValue,
			wantPath: pathAzAccount,
		},
		{
			name:     "azure, no container",
			doc:      "version: 2\nconnections:\n  g:\n    type: azureBlobStorage\n    accountName: a\n",
			wantErr:  bootstrap.ErrMissingValue,
			wantPath: pathAzContainer,
		},
		{
			name: "azure, invalid account name",
			doc: "version: 2\nconnections:\n  g:\n    type: azureBlobStorage\n" +
				"    accountName: acct.evil\n    container: c\n",
			wantErr:  bootstrap.ErrInvalidValue,
			wantPath: pathAzAccount,
		},
		{
			name: "azure, invalid container",
			doc: "version: 2\nconnections:\n  g:\n    type: azureBlobStorage\n" +
				"    accountName: acct\n    container: c/../x\n",
			wantErr:  bootstrap.ErrInvalidValue,
			wantPath: pathAzContainer,
		},
		{
			name:     "gcs, a prefix that leaves the bucket",
			doc:      gcsDocHead + "    prefix: ../x\n",
			wantErr:  bootstrap.ErrInvalidValue,
			wantPath: pathPrefix,
		},
		{
			name:     "azure, a prefix with a leading slash",
			doc:      azDocHead + "    prefix: /x\n",
			wantErr:  bootstrap.ErrInvalidValue,
			wantPath: pathPrefix,
		},
		{
			name: "gcs, cleartext to another host", doc: gcsDocHead + "    endpoint: http://storage.example.com/\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: pathEnd,
		},
		{
			name:     "azure, credentials in the endpoint",
			doc:      azDocHead + "    endpoint: https://u:" + canaryToken() + "@blob.example.com\n",
			wantErr:  bootstrap.ErrInvalidValue,
			wantPath: pathEnd,
		},
		{
			name:     "azure, cleartext to another host",
			doc:      azDocHead + "    endpoint: http://blob.example.com/acct\n",
			wantErr:  bootstrap.ErrInvalidValue,
			wantPath: pathEnd,
		},
		{
			name:     "azure, a signature in the query",
			doc:      azDocHead + "    endpoint: https://blob.example.com/acct?sig=" + canaryToken() + "\n",
			wantErr:  bootstrap.ErrInvalidValue,
			wantPath: pathEnd,
		},
		{
			name:     "gcs, a fragment",
			doc:      gcsDocHead + "    endpoint: https://storage.example.com/#" + canaryToken() + "\n",
			wantErr:  bootstrap.ErrInvalidValue,
			wantPath: pathEnd,
		},
		{
			name:     "gcs, an empty query mark",
			doc:      gcsDocHead + "    endpoint: https://storage.example.com/?\n",
			wantErr:  bootstrap.ErrInvalidValue,
			wantPath: pathEnd,
		},
		{
			name:     "gcs, credentials in the endpoint",
			doc:      gcsDocHead + "    endpoint: https://" + canaryToken() + "@storage.example.com/\n",
			wantErr:  bootstrap.ErrInvalidValue,
			wantPath: pathEnd,
		},
		{
			name:     "gcs, another scheme",
			doc:      gcsDocHead + "    endpoint: ftp://127.0.0.1/\n",
			wantErr:  bootstrap.ErrInvalidValue,
			wantPath: pathEnd,
		},
		{
			name:     "gcs, a mapped address that is not a loopback name",
			doc:      gcsDocHead + "    endpoint: http://[::ffff:10.0.0.1]/\n",
			wantErr:  bootstrap.ErrInvalidValue,
			wantPath: pathEnd,
		},
		{
			name: "gcs, a request timeout above the bound", doc: gcsDocHead + "    timeouts: {request: 11m}\n",
			wantErr: bootstrap.ErrInvalidValue, wantPath: pathTime,
		},
		{
			name: "azure, a zero timeout", doc: azDocHead + "    timeouts: {request: 0s}\n",
			wantErr: bootstrap.ErrInvalidDuration, wantPath: pathTime,
		},
		{
			name: "gcs, an inline key", doc: gcsDocHead + "    credentialsJson: " + canaryToken() + "\n",
			wantErr: bootstrap.ErrInlineSecret, wantPath: "connections.g.credentialsJson",
		},
		{
			name: "azure, an inline key", doc: azDocHead + "    accountKey: " + canaryToken() + "\n",
			wantErr: bootstrap.ErrInlineSecret, wantPath: "connections.g." + tcAccountkey,
		},
		{
			name:     "azure, a key from a bad variable name",
			doc:      azDocHead + "    accountKey: {fromEnv: \"not a name\"}\n",
			wantErr:  bootstrap.ErrInvalidSecret,
			wantPath: "connections.g.accountKey.fromEnv",
		},
		{
			name: "gcs, an s3 key", doc: gcsDocHead + "    region: us-east-1\n",
			wantErr: bootstrap.ErrUnknownKey, wantPath: "connections.g.region",
		},
		{
			name: "azure, a negative timeout", doc: azDocHead + "    timeouts: {request: -5s}\n",
			wantErr: bootstrap.ErrInvalidDuration, wantPath: pathTime,
		},
		{
			name: "gcs, an account name", doc: gcsDocHead + "    accountName: acct\n",
			wantErr: bootstrap.ErrUnknownKey, wantPath: "connections.g.accountName",
		},
		{
			name: "gcs, an account key", doc: gcsDocHead + "    accountKey: {fromEnv: TOKEN}\n",
			wantErr: bootstrap.ErrUnknownKey, wantPath: "connections.g.accountKey",
		},
		{
			name: "gcs, a container", doc: gcsDocHead + "    container: c\n",
			wantErr: bootstrap.ErrUnknownKey, wantPath: "connections.g.container",
		},
		{
			name: "azure, a bucket", doc: azDocHead + "    bucket: b\n",
			wantErr: bootstrap.ErrUnknownKey, wantPath: pathBucket,
		},
		{
			name: "azure, a key file", doc: azDocHead + "    credentialsJson: {fromEnv: TOKEN}\n",
			wantErr: bootstrap.ErrUnknownKey, wantPath: "connections.g.credentialsJson",
		},
		{
			name: "gcs, an s3 exporter on it", doc: gcsDocHead + "exporters: {e: {kind: s3, connection: g}}\n",
			wantErr: bootstrap.ErrWrongConnectionType, wantPath: pathExporterConn,
		},
		{
			name: "the old planned name", doc: "version: 2\nconnections:\n  g:\n    type: gcs\n",
			wantErr: bootstrap.ErrUnknownType, wantPath: "connections.g.type",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg, err := bootstrap.Parse([]byte(tt.doc), nil, bootstrap.LoadOptions{})

			if tt.wantErr == nil {
				require.NoError(t, err)
				assert.Equal(t, tt.wantType, cfg.Connections["g"].Type())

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

func TestCloudConnection_Defaults(t *testing.T) {
	t.Parallel()

	gcs, err := bootstrap.Parse([]byte(gcsDocHead), nil, bootstrap.LoadOptions{})
	require.NoError(t, err)

	az, err := bootstrap.Parse([]byte(azDocHead), nil, bootstrap.LoadOptions{})
	require.NoError(t, err)

	gcsConn, azConn := gcs.Connections["g"].Cloud.Google, az.Connections["g"].Cloud.Azure

	assert.Equal(t, 30*time.Second, time.Duration(*gcsConn.Timeouts.Request))
	assert.Equal(t, 30*time.Second, time.Duration(*azConn.Timeouts.Request))
	assert.Equal(t, cloudtimeout.Default, time.Duration(*gcsConn.Timeouts.Request))
	assert.Empty(t, gcsConn.Prefix)
	assert.Empty(t, gcsConn.Endpoint)
	assert.False(t, gcsConn.CredentialsJSON.IsSet())
	assert.Empty(t, azConn.Endpoint)
	assert.False(t, azConn.AccountKey.IsSet())
}

// TestCloudConnection_DumpsShowReferencesOnly: a credential is a reference in every printed or encoded form.
func TestCloudConnection_DumpsShowReferencesOnly(t *testing.T) {
	t.Parallel()

	opts := options(envMap{}, nil, true)

	for name, doc := range map[string]string{
		"gcs":   gcsDocHead + "    credentialsJson: " + canaryToken() + "\n",
		"azure": azDocHead + "    accountKey: " + canaryToken() + "\n",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			cfg, err := bootstrap.Parse([]byte(doc), nil, opts)
			require.NoError(t, err)

			asJSON, err := json.Marshal(cfg, jsonkit.Wire())
			require.NoError(t, err)

			asYAML, err := yaml.Marshal(cfg)
			require.NoError(t, err)

			for form, out := range map[string]string{
				logFormatDefault: string(asJSON), kindYAML: string(asYAML), "%v": fmt.Sprintf("%v", cfg.Connections["g"]),
				fmtPlus: fmt.Sprintf(fmtPlus, cfg.Connections["g"]),
			} {
				assert.NotContains(t, out, "CANARY", form)
			}
		})
	}
}

func TestFileConnectionAndRetiredKey(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		doc      string
		wantErr  error
		wantPath string
		wantText string
	}{
		{
			name:    "file without a path",
			doc:     "version: 2\nconnections:\n  disk: {type: file}\n",
			wantErr: bootstrap.ErrMissingValue, wantPath: "connections.disk.path",
			wantText: "connections.disk.path (line 3): required value missing",
		},
		{
			name:    "file with an s3 key",
			doc:     "version: 2\nconnections:\n  disk: {type: file, path: /x, bucket: b}\n",
			wantErr: bootstrap.ErrUnknownKey, wantPath: "connections.disk.bucket",
			wantText: "connections.disk.bucket (line 3): unknown key: \"bucket\"",
		},
		{
			name:    "the old controlPlane section names the new key",
			doc:     "version: 2\ncontrolPlane:\n  cacheDir: /var/cache\n",
			wantErr: bootstrap.ErrUnknownKey, wantPath: "controlPlane",
			wantText: "controlPlane (line 2): unknown key: \"controlPlane\" is gone: " +
				"the cache directory is the top-level key \"cacheDir\" (was controlPlane.cacheDir)",
		},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			cfg, err := bootstrap.Parse([]byte(tcase.doc), nil, bootstrap.LoadOptions{})
			if tcase.wantErr == nil {
				require.NoError(t, err)
				assert.Equal(t, bootstrap.TypeFile, cfg.Connections["disk"].Type())
				assert.Equal(t, "/srv/control", cfg.Connections["disk"].File.Path)

				return
			}

			require.ErrorIs(t, err, tcase.wantErr)

			var perr *bootstrap.Error

			require.ErrorAs(t, err, &perr)
			assert.Equal(t, tcase.wantPath, perr.Path)
			assert.Equal(t, tcase.wantText, err.Error())
		})
	}
}

// The schema and the loader agree on the store connections. Every case where they do not is a known limitation of
// the schema, listed here: a new disagreement fails the test.
func TestStoreSchemaAndLoaderAgree(t *testing.T) {
	t.Parallel()

	raw, err := os.ReadFile("../../../.schema/bootstrap-schema.json")
	require.NoError(t, err)

	checker, root, err := newSchemaChecker(raw)
	require.NoError(t, err)

	const head = "version: 2\nconnections:\n  v: "

	tests := []struct {
		name string
		doc  string
		// limitation says why the schema and the loader differ; empty when they agree
		limitation   string
		wantSchemaOK bool
		wantLoadOK   bool
	}{
		{name: "redis ok", doc: `{type: redis, addresses: ["h:1"]}`, wantSchemaOK: true, wantLoadOK: true},
		{name: "valkey ok", doc: `{type: valkey, addresses: ["h:1"]}`, wantSchemaOK: true, wantLoadOK: true},
		{name: "redis without addresses", doc: `{type: redis}`},
		{name: "valkey without addresses", doc: `{type: valkey}`},
		{name: "empty addresses", doc: `{type: redis, addresses: []}`},
		{name: "empty address", doc: `{type: redis, addresses: [""]}`},
		{name: "address with white space", doc: `{type: redis, addresses: ["redis :6379"]}`},
		{name: "IPv6 without brackets", doc: `{type: redis, addresses: ["::1:6379"]}`},
		{name: "port with a leading zero", doc: `{type: redis, addresses: ["redis:06379"]}`},
		{name: "signed port", doc: `{type: redis, addresses: ["redis:+6379"]}`},
		{name: "bracketed IPv6", doc: `{type: redis, addresses: ["[::1]:6379"]}`, wantSchemaOK: true, wantLoadOK: true},
		{
			name: "port out of range", doc: `{type: redis, addresses: ["h:99999"]}`, wantSchemaOK: true,
			limitation: "the schema does not check the range of the port",
		},
		{
			name: "credentials in the address", doc: `{type: redis, addresses: ["u:p@h:1"]}`,
			wantSchemaOK: false, wantLoadOK: false,
		},
		{name: "cluster with a database", doc: `{type: redis, addresses: ["h:1"], cluster: true, db: 1}`},
		{name: "several addresses with a database", doc: `{type: redis, addresses: ["h:1", "h:2"], db: 1}`},
		{
			name:         "database 0 of a cluster",
			doc:          `{type: redis, addresses: ["h:1", "h:2"], db: 0}`,
			wantSchemaOK: true,
			wantLoadOK:   true,
		},
		{
			name:         "single node with a database",
			doc:          `{type: redis, addresses: ["h:1"], db: 2}`,
			wantSchemaOK: true,
			wantLoadOK:   true,
		},
		{
			name: "two addresses and a single client",
			doc:  `{type: valkey, addresses: ["h:1", "h:2"], forceSingleClient: true}`,
		},
		{
			name:         "one address and a single client",
			doc:          `{type: valkey, addresses: ["h:1"], forceSingleClient: true}`,
			wantSchemaOK: true,
			wantLoadOK:   true,
		},
		{name: "ca bundle without tls", doc: `{type: redis, addresses: ["h:1"], tls: {caBundleFile: /ca.pem}}`},
		{
			name: "server name with tls off",
			doc:  `{type: redis, addresses: ["h:1"], tls: {enable: false, serverName: x}}`,
		},
		{
			name:         "ca bundle with tls",
			doc:          `{type: redis, addresses: ["h:1"], tls: {enable: true, caBundleFile: /ca.pem}}`,
			wantSchemaOK: true,
			wantLoadOK:   true,
		},
		{
			name: "negative pool size", doc: `{type: redis, addresses: ["h:1"], poolSize: 0}`,
		},
		{name: "bad pipelining", doc: `{type: valkey, addresses: ["h:1"], pipelining: never}`},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			doc := head + tcase.doc + "\n"

			var value any

			require.NoError(t, yaml.Unmarshal([]byte(doc), &value))
			assert.Equal(t, tcase.wantSchemaOK, len(checker.check("", root, value)) == 0, "schema")

			_, loadErr := bootstrap.Parse([]byte(doc), nil, options(nil, nil, false))
			assert.Equal(t, tcase.wantLoadOK, loadErr == nil, "loader")

			if tcase.limitation == "" {
				assert.Equal(t, tcase.wantSchemaOK, tcase.wantLoadOK, "no listed limitation: they must agree")
			} else {
				assert.NotEqual(t, tcase.wantSchemaOK, tcase.wantLoadOK, tcase.limitation)
			}
		})
	}
}

// canaryToken returns the fake value that the tests use.
func canaryToken() string {
	return testsecret.Decode("dG9rZW4tQ0FOQVJZLXZhbHVl")
}
