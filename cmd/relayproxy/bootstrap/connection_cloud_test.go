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
	gcsDocHead = "version: 2\nconnections:\n  g:\n    type: googleStorage\n    bucket: control\n"
	azDocHead  = "version: 2\nconnections:\n  g:\n    type: azureBlobStorage\n    accountName: acct\n" +
		"    container: control\n"
	pathPrefix   = "connections.g.prefix"
	pathEnd      = "connections.g.endpoint"
	pathTime     = "connections.g.timeouts.request"
	keyCredsJSON = "credentialsJson"
	kindYAML     = "yaml"
	plane        = "flagSets: {sources: [{connection: g}]}\n"
)

func TestCloudConnection_Validation(t *testing.T) {
	t.Parallel()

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
			name: "azure, every setting", wantType: bootstrap.TypeAzureBlobStorage,
			doc: azDocHead + "    prefix: tenant/a\n    endpoint: https://blob.example.com/acct\n" +
				"    accountKey: {fromEnv: TOKEN}\n    timeouts: {request: 9s}\n",
		},
		{
			name: "gcs, no bucket", doc: "version: 2\nconnections:\n  g:\n    type: googleStorage\n",
			wantErr: bootstrap.ErrMissingValue, wantPath: "connections.g.bucket",
		},
		{
			name:     "azure, no account",
			doc:      "version: 2\nconnections:\n  g:\n    type: azureBlobStorage\n    container: c\n",
			wantErr:  bootstrap.ErrMissingValue,
			wantPath: "connections.g.accountName",
		},
		{
			name:     "azure, no container",
			doc:      "version: 2\nconnections:\n  g:\n    type: azureBlobStorage\n    accountName: a\n",
			wantErr:  bootstrap.ErrMissingValue,
			wantPath: "connections.g.container",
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
			doc:      azDocHead + "    endpoint: https://u:" + canaryToken + "@blob.example.com\n",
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
			doc:      azDocHead + "    endpoint: https://blob.example.com/acct?sig=" + canaryToken + "\n",
			wantErr:  bootstrap.ErrInvalidValue,
			wantPath: pathEnd,
		},
		{
			name:     "gcs, a fragment",
			doc:      gcsDocHead + "    endpoint: https://storage.example.com/#" + canaryToken + "\n",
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
			doc:      gcsDocHead + "    endpoint: https://" + canaryToken + "@storage.example.com/\n",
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
			name: "gcs, an inline key", doc: gcsDocHead + "    credentialsJson: " + canaryToken + "\n",
			wantErr: bootstrap.ErrInlineSecret, wantPath: "connections.g.credentialsJson",
		},
		{
			name: "azure, an inline key", doc: azDocHead + "    accountKey: " + canaryToken + "\n",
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
			wantErr: bootstrap.ErrUnknownKey, wantPath: "connections.g.bucket",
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
	assert.Equal(t, storekit.DefaultCloudRequestTimeout, time.Duration(*gcsConn.Timeouts.Request))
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
		"gcs":   gcsDocHead + "    credentialsJson: " + canaryToken + "\n",
		"azure": azDocHead + "    accountKey: " + canaryToken + "\n",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			cfg, err := bootstrap.Parse([]byte(doc), nil, opts)
			require.NoError(t, err)

			asJSON, err := json.Marshal(cfg)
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
