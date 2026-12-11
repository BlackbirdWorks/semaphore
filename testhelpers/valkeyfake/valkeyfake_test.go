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

// TestStore_GetAndExpiry: GET answers the string of a key, the nil reply for a missing key and for one past its expiry.
func TestStore_GetAndExpiry(t *testing.T) {
	t.Parallel()

	instant := time.Date(2099, 1, 1, 0, 0, 0, 0, time.UTC)
	fake := valkeyfake.Start(t, func() time.Time { return instant })

	client, err := valkeygo.NewClient(valkeygo.ClientOption{
		InitAddress: []string{fake.Addr()}, DisableCache: true, DisableRetry: true, ForceSingleClient: true,
	})
	require.NoError(t, err)
	t.Cleanup(client.Close)

	require.NoError(t, client.Do(t.Context(), client.B().Set().Key("k").Value("id-1").ExSeconds(60).Build()).Error())
	require.NoError(
		t,
		client.Do(t.Context(), client.B().Set().Key("old").Value("x").ExatTimestamp(instant.Unix()).Build()).Error(),
	)

	got, err := client.Do(t.Context(), client.B().Get().Key("k").Build()).ToString()
	require.NoError(t, err)
	assert.Equal(t, "id-1", got)

	for _, key := range []string{"never", "old"} {
		_, err = client.Do(t.Context(), client.B().Get().Key(key).Build()).ToString()
		assert.True(t, valkeygo.IsValkeyNil(err), key)
	}
}

// TestStore_DenyAndAllow: a denied command answers its text, inside MULTI it discards the transaction, and Allow lifts
// it.
func TestStore_DenyAndAllow(t *testing.T) {
	t.Parallel()

	fake := valkeyfake.Start(t, time.Now)

	client, err := valkeygo.NewClient(valkeygo.ClientOption{
		InitAddress: []string{fake.Addr()}, DisableCache: true, DisableRetry: true, ForceSingleClient: true,
	})
	require.NoError(t, err)
	t.Cleanup(client.Close)

	fake.Deny("NOPERM no permissions to run the 'set' command", "set")

	replies := client.DoMulti(t.Context(),
		client.B().Multi().Build(),
		client.B().Set().Key("a").Value("1").Build(),
		client.B().Exec().Build(),
	)
	require.NoError(t, replies[0].Error())
	require.Error(t, replies[1].Error())
	assert.Contains(t, replies[1].Error().Error(), "NOPERM")
	assert.Contains(t, replies[2].Error().Error(), "EXECABORT")
	assert.Empty(t, fake.Snapshot(), "nothing was applied")

	fake.Allow("SET")

	require.NoError(t, client.Do(t.Context(), client.B().Set().Key("a").Value("1").Build()).Error())
	assert.Contains(t, fake.Snapshot(), "a")
}

// TestStore_DenyAtExec: a command refused at EXEC queues, the others run, and the refusal is the reply inside the EXEC
// array; Allow lifts it.
func TestStore_DenyAtExec(t *testing.T) {
	t.Parallel()

	fake := valkeyfake.Start(t, time.Now)

	client, err := valkeygo.NewClient(valkeygo.ClientOption{
		InitAddress: []string{fake.Addr()}, DisableCache: true, DisableRetry: true, ForceSingleClient: true,
	})
	require.NoError(t, err)
	t.Cleanup(client.Close)

	fake.DenyAtExec("NOPERM no permissions to run the 'set' command", "set")

	replies := client.DoMulti(t.Context(),
		client.B().Multi().Build(),
		client.B().Hincrby().Key("h").Field("f").Increment(2).Build(),
		client.B().Set().Key("a").Value("1").Build(),
		client.B().Exec().Build(),
	)
	require.NoError(t, replies[2].Error(), "the command queued")

	elems, err := replies[3].ToArray()
	require.NoError(t, err)
	require.Len(t, elems, 2)
	require.NoError(t, elems[0].Error())
	assert.Contains(t, elems[1].Error().Error(), "NOPERM")
	assert.NotContains(t, fake.Snapshot(), "a")
	assert.Contains(t, fake.Snapshot(), "h", "the others were applied")

	fake.Allow("SET")

	replies = client.DoMulti(t.Context(),
		client.B().Multi().Build(),
		client.B().Set().Key("a").Value("1").Build(),
		client.B().Exec().Build(),
	)
	elems, err = replies[2].ToArray()
	require.NoError(t, err)
	require.Len(t, elems, 1)
	require.NoError(t, elems[0].Error(), "Allow lifted the refusal at EXEC")
	assert.Contains(t, fake.Snapshot(), "a")
}

// TestStore_LostExecHonoursDenyAtExec: a lost answer drops the reply, not the refusal at EXEC: the refused command
// does not run, the others do.
func TestStore_LostExecHonoursDenyAtExec(t *testing.T) {
	t.Parallel()

	fake := valkeyfake.Start(t, time.Now)

	client, err := valkeygo.NewClient(valkeygo.ClientOption{
		InitAddress: []string{fake.Addr()}, DisableCache: true, DisableRetry: true, ForceSingleClient: true,
	})
	require.NoError(t, err)
	t.Cleanup(client.Close)

	fake.DenyAtExec("NOPERM no permissions to run the 'set' command", "set")
	fake.InjectLostExec(true, 0)

	replies := client.DoMulti(t.Context(),
		client.B().Multi().Build(),
		client.B().Hincrby().Key("h").Field("f").Increment(2).Build(),
		client.B().Set().Key("a").Value("1").Build(),
		client.B().Exec().Build(),
	)
	require.Error(t, replies[3].Error(), "the answer was lost")
	assert.Contains(t, fake.Snapshot(), "h", "the allowed command ran")
	assert.NotContains(t, fake.Snapshot(), "a", "the refused command did not run")
}

// TestStore_LostExecFiresOnTheNextExec: a lost-answer fault fires on the next EXEC and always loses its answer, also
// for a transaction that the server discards (a refused command), and Pending tells that it was used.
func TestStore_LostExecFiresOnTheNextExec(t *testing.T) {
	t.Parallel()

	fake := valkeyfake.Start(t, time.Now)

	client, err := valkeygo.NewClient(valkeygo.ClientOption{
		InitAddress: []string{fake.Addr()}, DisableCache: true, DisableRetry: true, ForceSingleClient: true,
	})
	require.NoError(t, err)
	t.Cleanup(client.Close)

	fake.Deny("NOPERM no permissions to run the 'set' command", "set")
	fake.InjectLostExec(true, 0)
	require.Equal(t, 1, fake.Pending())

	replies := client.DoMulti(t.Context(),
		client.B().Multi().Build(),
		client.B().Set().Key("k").Value("1").Build(),
		client.B().Exec().Build(),
	)

	last := replies[len(replies)-1]
	require.Error(t, last.Error())
	assert.NotContains(t, last.Error().Error(), "EXECABORT", "the answer was lost, not given")
	assert.Zero(t, fake.Pending(), "the fault is used up by that EXEC")
}

const roleMaster = "master"

func TestStore_Role(t *testing.T) {
	t.Parallel()

	tests := map[string]struct {
		role     string
		wantRole string
		wantLen  int
	}{
		"a primary by default":  {role: "", wantRole: roleMaster, wantLen: 3},
		"a replica":             {role: "slave", wantRole: "slave", wantLen: 5},
		"a primary set by name": {role: roleMaster, wantRole: roleMaster, wantLen: 3},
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

			if tt.role != "" {
				fake.SetRole(tt.role)
			}

			reply, err := client.Do(t.Context(), client.B().Role().Build()).ToArray()
			require.NoError(t, err)
			require.Len(t, reply, tt.wantLen)

			role, err := reply[0].ToString()
			require.NoError(t, err)
			assert.Equal(t, tt.wantRole, role)
			assert.Empty(t, fake.Commands(), "ROLE is not logged")
		})
	}
}
