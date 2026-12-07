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

func TestStore_RefusalsOfTheTransactionFrame(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		inject     func(fake *valkeyfake.Store)
		wantFirst  string
		wantSecond string
	}{
		{
			name:       "every command refused",
			inject:     func(f *valkeyfake.Store) { f.RejectAll("WRONGPASS bad") },
			wantFirst:  "WRONGPASS bad",
			wantSecond: "WRONGPASS bad",
		},
		{
			name:       "MULTI refused only",
			inject:     func(f *valkeyfake.Store) { f.InjectMultiReply("NOPERM no multi", 0) },
			wantFirst:  "NOPERM no multi",
			wantSecond: "EXEC without MULTI",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fake := valkeyfake.Start(t, time.Now)

			client, err := valkeygo.NewClient(valkeygo.ClientOption{
				InitAddress: []string{fake.Addr()}, DisableCache: true, DisableRetry: true, ForceSingleClient: true,
			})
			require.NoError(t, err)
			t.Cleanup(client.Close)

			tt.inject(fake)

			replies := client.DoMulti(t.Context(), client.B().Multi().Build(), client.B().Exec().Build())
			require.ErrorContains(t, replies[0].Error(), tt.wantFirst)
			require.ErrorContains(t, replies[1].Error(), tt.wantSecond)

			fake.RejectAll("")

			require.NoError(t, client.Do(t.Context(), client.B().Multi().Build()).Error(), "the refusal ends")
		})
	}
}

// TestStore_SetExistsAndLostExec: SET with EX and EXAT, EXISTS (an expired key is gone), and an EXEC whose answer is
// lost with and without the commands having run.
func TestStore_SetExistsAndLostExec(t *testing.T) {
	t.Parallel()

	instant := time.Date(2099, 1, 1, 0, 0, 0, 0, time.UTC)

	tests := []struct {
		name       string
		lostExec   bool
		apply      bool
		wantExists int64
		wantExpire int64
		wantEx     int64
	}{
		{
			name:       "a plain transaction",
			wantExists: 1,
			wantExpire: instant.Add(time.Hour).Unix(),
			wantEx:     instant.Unix() + 60,
		},
		{
			name:       "lost after it ran",
			lostExec:   true,
			apply:      true,
			wantExists: 1,
			wantExpire: instant.Add(time.Hour).Unix(),
			wantEx:     instant.Unix() + 60,
		},
		{name: "lost before it ran", lostExec: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fake := valkeyfake.Start(t, func() time.Time { return instant })

			client, err := valkeygo.NewClient(valkeygo.ClientOption{
				InitAddress: []string{fake.Addr()}, DisableCache: true, DisableRetry: true, ForceSingleClient: true,
			})
			require.NoError(t, err)
			t.Cleanup(client.Close)

			if tt.lostExec {
				fake.InjectLostExec(tt.apply, 0)
			}

			replies := client.DoMulti(t.Context(),
				client.B().Multi().Build(),
				client.B().Set().Key("k").Value("1").ExatTimestamp(instant.Add(time.Hour).Unix()).Build(),
				client.B().Set().Key("e").Value("1").ExSeconds(60).Build(),
				client.B().Exec().Build(),
			)
			assert.Equal(t, tt.lostExec, replies[len(replies)-1].Error() != nil, "the answer of EXEC")

			held, err := valkeygo.NewClient(valkeygo.ClientOption{
				InitAddress: []string{fake.Addr()}, DisableCache: true, DisableRetry: true, ForceSingleClient: true,
			})
			require.NoError(t, err)
			t.Cleanup(held.Close)

			got, err := held.Do(t.Context(), held.B().Exists().Key("k").Build()).AsInt64()
			require.NoError(t, err)
			assert.Equal(t, tt.wantExists, got)
			assert.Equal(t, tt.wantExpire, fake.Snapshot()["k"].ExpireAt)
			assert.Equal(t, tt.wantEx, fake.Snapshot()["e"].ExpireAt)
		})
	}
}

// TestStore_ExistsExpired: a key past its expiry does not exist.
func TestStore_ExistsExpired(t *testing.T) {
	t.Parallel()

	instant := time.Date(2099, 1, 1, 0, 0, 0, 0, time.UTC)
	fake := valkeyfake.Start(t, func() time.Time { return instant })

	client, err := valkeygo.NewClient(valkeygo.ClientOption{
		InitAddress: []string{fake.Addr()}, DisableCache: true, DisableRetry: true, ForceSingleClient: true,
	})
	require.NoError(t, err)
	t.Cleanup(client.Close)

	require.NoError(t, client.Do(t.Context(),
		client.B().Set().Key("old").Value("1").ExatTimestamp(instant.Add(-time.Second).Unix()).Build()).Error())

	got, err := client.Do(t.Context(), client.B().Exists().Key("old").Build()).AsInt64()
	require.NoError(t, err)
	assert.Zero(t, got)

	got, err = client.Do(t.Context(), client.B().Exists().Key("never").Build()).AsInt64()
	require.NoError(t, err)
	assert.Zero(t, got)
}
