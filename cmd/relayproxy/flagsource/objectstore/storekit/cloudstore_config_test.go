package storekit_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/azurestore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/gcsstore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/storetest"
)

const (
	cloudSecret   = "S3CR3T-VALUE-0123456789"
	msgNoBucket   = "the bucket or container is required"
	msgBadPrefix  = "the prefix is not a clean relative path"
	msgBadTimeout = "the request timeout is out of bounds"
)

// TestCloudStore_NeverPrintsASecret: no way to print, encode or log the settings or the stores shows a credential.
func TestCloudStore_NeverPrintsASecret(t *testing.T) {
	t.Parallel()

	secret := storekit.NewSecret(cloudSecret)
	gcsCfg := gcsstore.Config{Bucket: "b", CredentialsJSON: secret}
	azCfg := azurestore.Config{AccountName: "a", Container: "c", AccountKey: secret}

	gcs, err := gcsstore.New(
		t.Context(),
		&gcsstore.Config{Bucket: "b", Endpoint: loopback},
	)
	require.NoError(t, err)

	t.Cleanup(func() { _ = gcs.Close() })

	azStore, err := azurestore.New(&azurestore.Config{
		AccountName: "a",
		Container:   "c",
		Endpoint:    "http://127.0.0.1:1/a",
		AccountKey:  storekit.NewSecret(azKey()),
	})
	require.NoError(t, err)

	t.Cleanup(azStore.CloseIdleConnections)

	values := map[string]any{
		"secret": secret, "secret pointer": &secret, "gcs config": gcsCfg, "gcs config pointer": &gcsCfg,
		"azure config": azCfg, "azure config pointer": &azCfg,
	}

	for name, value := range values {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			var logged bytes.Buffer

			slog.New(slog.NewTextHandler(&logged, nil)).
				LogAttrs(t.Context(), slog.LevelInfo, "x", slog.Any("value", value))

			asJSON, jsonErr := json.Marshal(value)
			require.NoError(t, jsonErr)

			asYAML, yamlErr := yaml.Marshal(value)
			require.NoError(t, yamlErr)

			for _, out := range []string{
				fmt.Sprintf("%v", value), fmt.Sprintf("%+v", value), fmt.Sprintf("%#v", value), fmt.Sprintf("%s", value),
				string(asJSON), string(asYAML), logged.String(),
			} {
				assert.NotContains(t, out, cloudSecret)
			}
		})
	}

	assert.Equal(t, "GCSStore{b}", fmt.Sprintf("%+v", gcs))
	assert.Equal(t, "AzureBlobStore{c}", fmt.Sprintf("%#v", azStore))
}

func TestCloudStore_ContextEnds(t *testing.T) {
	t.Parallel()

	tests := []struct {
		build func(t *testing.T, handler http.Handler) objectstore.ObjectStore
		name  string
	}{{name: nameGCS, build: gcsStoreOnPrefix("")}, {name: nameAzure, build: azStoreOnPrefix("")}}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := tt.build(t, storetest.Answer{Status: http.StatusOK})

			ctx, cancel := context.WithCancel(t.Context())
			cancel()

			_, err := store.Get(ctx, objectstore.GetRequest{Key: keyYAML, Limit: 10})

			require.ErrorIs(t, err, context.Canceled)

			fetchErr, ok := errors.AsType[*objectstore.FetchError](err)
			require.True(t, ok)
			assert.True(t, fetchErr.Retryable)
		})
	}
}
