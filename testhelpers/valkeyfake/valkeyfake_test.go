package valkeyfake_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	valkeygo "github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/testhelpers/valkeyfake"
)

func TestStore_Close(t *testing.T) {
	t.Parallel()

	fake, err := valkeyfake.New(t.Context(), time.Now)
	require.NoError(t, err)

	assert.NotPanics(t, func() {
		fake.Close()
		fake.Close()
	}, "a second close does nothing")
}

func TestStore_PingFault(t *testing.T) {
	t.Parallel()

	tests := map[string]struct {
		inject  func(fake *valkeyfake.Store)
		wantErr string
	}{
		"no fault":              {inject: func(*valkeyfake.Store) {}},
		"data faults skip ping": {inject: func(f *valkeyfake.Store) { f.Inject(valkeyfake.FaultError, 0) }},
		"named reply": {
			inject:  func(f *valkeyfake.Store) { f.InjectPingReply("NOPERM denied") },
			wantErr: "NOPERM denied",
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			fake := valkeyfake.Start(t, time.Now)

			client, err := valkeygo.NewClient(valkeygo.ClientOption{
				InitAddress: []string{fake.Addr()}, DisableCache: true, DisableRetry: true, ForceSingleClient: true,
			})
			require.NoError(t, err)
			t.Cleanup(client.Close)

			tt.inject(fake)

			err = client.Do(t.Context(), client.B().Ping().Build()).Error()
			if tt.wantErr == "" {
				require.NoError(t, err)

				return
			}

			require.ErrorContains(t, err, tt.wantErr)
			assert.Empty(t, fake.Commands(), "a ping is not logged")
		})
	}
}
