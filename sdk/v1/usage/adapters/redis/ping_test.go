package redis_test

import (
	"context"
	"testing"

	goredis "github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	adapter "github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/redis"
	"github.com/blackbirdworks/semaphore/testhelpers/valkeyfake"
)

func TestClient_Ping(t *testing.T) {
	t.Parallel()

	tests := map[string]struct {
		wantErr   error
		reply     string
		cancelled bool
	}{
		"server answers":    {},
		"server refuses":    {reply: "NOAUTH Authentication required for 10.1.2.3", wantErr: adapter.ErrReplied},
		"context cancelled": {cancelled: true, wantErr: context.Canceled},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			server := newFake(t)
			if tt.reply != "" {
				server.store.InjectReply(tt.reply, 0)
			}

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			if tt.cancelled {
				cancel()
			}

			err := adapter.Client{UniversalClient: server.client}.Ping(ctx)
			if tt.wantErr == nil {
				require.NoError(t, err)

				return
			}

			require.ErrorIs(t, err, tt.wantErr)
			assert.NotContains(t, err.Error(), "10.1.2.3")
		})
	}
}

func TestClient_PingUnavailable(t *testing.T) {
	t.Parallel()

	fake, err := valkeyfake.New(t.Context(), now)
	require.NoError(t, err)

	client := goredis.NewUniversalClient(&goredis.UniversalOptions{
		Addrs: []string{fake.Addr()}, Protocol: 2, DisableIdentity: true, MaxRetries: -1, DialerRetries: 1,
	})

	adapterClient := adapter.Client{UniversalClient: client}
	t.Cleanup(adapterClient.Close)

	fake.Close()

	require.ErrorIs(t, adapterClient.Ping(t.Context()), adapter.ErrUnavailable)
}
