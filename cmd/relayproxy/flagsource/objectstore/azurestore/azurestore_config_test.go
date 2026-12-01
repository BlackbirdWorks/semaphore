package azurestore_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/azurestore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/storekit"
)

const (
	cloudSecret   = "S3CR3T-VALUE-0123456789"
	msgNoBucket   = "the bucket or container is required"
	msgBadPrefix  = "the prefix is not a clean relative path"
	msgBadTimeout = "the request timeout is out of bounds"
)

func TestNewAzureBlobStore(t *testing.T) {
	t.Parallel()

	good := azurestore.Config{
		AccountName: "a",
		Container:   "c",
		Endpoint:    "http://127.0.0.1:1/a",
		AccountKey:  storekit.NewSecret(azKey()),
	}

	tests := []struct {
		change func(*azurestore.Config)
		name   string
		want   string
	}{
		{name: "minimal", change: func(*azurestore.Config) {}},
		{
			name:   "no account",
			change: func(c *azurestore.Config) { c.AccountName = "" },
			want:   "the account name is required",
		},
		{
			name:   "no container",
			change: func(c *azurestore.Config) { c.Container = "" },
			want:   msgNoBucket,
		},
		{
			name:   "bad prefix",
			change: func(c *azurestore.Config) { c.Prefix = "../x" },
			want:   msgBadPrefix,
		},
		{
			name:   "cleartext endpoint",
			change: func(c *azurestore.Config) { c.Endpoint = "http://blob.example.com" },
			want:   "cleartext http is allowed for a loopback host only",
		},
		{
			name: "timeout over the bound",
			change: func(c *azurestore.Config) {
				c.RequestTimeout = storekit.MaxCloudRequestTimeout + time.Second
			},
			want: msgBadTimeout,
		},
		{
			name: "an account key that is no base64",
			change: func(c *azurestore.Config) {
				c.AccountKey = storekit.NewSecret(cloudSecret + "!")
			},
			want: "the account key is not valid",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg := good
			tt.change(&cfg)

			store, err := azurestore.New(&cfg)
			if tt.want == "" {
				require.NoError(t, err)
				store.CloseIdleConnections()

				return
			}

			require.ErrorIs(t, err, objectstore.ErrInvalidConfig)
			assert.Contains(t, err.Error(), tt.want)
			assert.NotContains(t, err.Error(), cloudSecret)
		})
	}
}

// TestNewAzureBlobStore_AccountKey: a key that is not valid is refused at start, and the refusal quotes nothing of it.
func TestNewAzureBlobStore_AccountKey(t *testing.T) {
	t.Parallel()

	_, err := azurestore.New(&azurestore.Config{
		AccountName: azAccount, Container: azContainer, AccountKey: storekit.NewSecret("not base64: " + cloudSecret),
	})

	require.ErrorIs(t, err, objectstore.ErrInvalidConfig)
	require.ErrorContains(t, err, "the account key is not valid")
	assert.NotContains(t, err.Error(), cloudSecret)
}

// TestNewAzureBlobStore_AmbientCredentials: with no key the store is built on the ambient credentials of the
// environment (which are asked for at the first request, not at start).
func TestNewAzureBlobStore_AmbientCredentials(t *testing.T) {
	t.Parallel()

	store, err := azurestore.New(&azurestore.Config{AccountName: azAccount, Container: azContainer})
	require.NoError(t, err)

	store.CloseIdleConnections()
}

// TestAzureBlobStore_Format: every verb prints the container and nothing of the setting.
func TestAzureBlobStore_Format(t *testing.T) {
	t.Parallel()

	store, err := azurestore.New(&azurestore.Config{
		AccountName: azAccount, Container: azContainer, Prefix: "tenant", AccountKey: storekit.NewSecret(azKey()),
	})
	require.NoError(t, err)

	t.Cleanup(store.CloseIdleConnections)

	for _, verb := range []string{"%v", "%+v", "%#v", "%s"} {
		got := fmt.Sprintf(verb, store)

		assert.Equal(t, "AzureBlobStore{"+azContainer+"}", got, verb)
		assert.NotContains(t, got, azKey(), verb)
	}
}
