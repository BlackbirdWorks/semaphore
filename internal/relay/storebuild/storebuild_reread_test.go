package storebuild_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/storebuild"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

const cacheAddress = "cache.example.com:6379"

// The readRetry block of a redis or valkey connection reaches the store: values outside the bounds are refused when
// the store is made, and the bounds themselves build.
func TestStore_ReadRetryReachesTheStore(t *testing.T) {
	t.Parallel()

	tests := []struct {
		read    *bootstrap.ReadRetry
		name    string
		wantErr bool
	}{
		{name: "unset"},
		{
			name: "retry and backoff",
			read: &bootstrap.ReadRetry{Retry: new(0), Backoff: new(bootstrap.Duration(time.Second))},
		},
		{name: "negative retry", read: &bootstrap.ReadRetry{Retry: new(-1)}, wantErr: true},
		{name: "too many retries", read: &bootstrap.ReadRetry{Retry: new(11)}, wantErr: true},
		{
			name: "too long a backoff", wantErr: true,
			read: &bootstrap.ReadRetry{Backoff: new(bootstrap.Duration(11 * time.Second))},
		},
	}

	for _, tt := range tests {
		t.Run("redis "+tt.name, func(t *testing.T) {
			t.Parallel()

			conn := &bootstrap.RedisConnection{Addresses: []string{cacheAddress}, ReadRetry: tt.read}

			store, err := storebuild.Redis(conn, options(nil, nil), tracing.Providers{})
			if tt.wantErr {
				require.ErrorIs(t, err, objectstore.ErrInvalidConfig)
				assert.Nil(t, store)

				return
			}

			require.NoError(t, err)
			require.NoError(t, store.Close(context.Background()))
		})

		t.Run("valkey "+tt.name, func(t *testing.T) {
			t.Parallel()

			conn := &bootstrap.ValkeyConnection{
				Addresses: []string{cacheAddress}, Pipelining: bootstrap.PipeliningAuto, ReadRetry: tt.read,
			}

			store, err := storebuild.Valkey(conn, options(nil, nil), tracing.Providers{})
			if tt.wantErr {
				require.ErrorIs(t, err, objectstore.ErrInvalidConfig)
				assert.Nil(t, store)

				return
			}

			require.NoError(t, err)
			require.NoError(t, store.Close(context.Background()))
		})
	}
}
