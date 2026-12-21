package segmentadmin_test

import (
	"strings"
	"testing"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/admintest"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/redisadmin"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/valkeyadmin"
)

const (
	// commitScriptStart and unlockScriptStart are the first lines of the commit and the unlock script: the stub refuses
	// the script that starts with them, as a server does to a user whose ACL lacks a command that the script calls.
	commitScriptStart = "\nlocal function record()"
	unlockScriptStart = "\nlocal removed = 0"
)

// aclAdapters are the two adapters of the store, over a stub at an address.
func aclAdapters() map[string]func(t *testing.T, addr string) segmentadmin.Store {
	return map[string]func(t *testing.T, addr string) segmentadmin.Store{
		"valkey": func(t *testing.T, addr string) segmentadmin.Store {
			t.Helper()

			client, err := valkey.NewClient(valkey.ClientOption{
				InitAddress: []string{addr}, ForceSingleClient: true, DisableCache: true,
			})
			require.NoError(t, err)

			return valkeyadmin.New(client)
		},
		"redis": func(t *testing.T, addr string) segmentadmin.Store {
			t.Helper()

			return redisadmin.New(redis.NewClient(&redis.Options{Addr: addr, MaxRetries: -1}))
		},
	}
}

// A script that the ACL refuses is a permission error that names the command, on both adapters: the swap is not sent
// again (a repeat of a script that stopped halfway answers "the temporary key is gone"), and a lock that could not be
// released says why.
func TestImport_ScriptRefusedByTheACL(t *testing.T) {
	t.Parallel()

	for adapter, newStore := range aclAdapters() {
		t.Run(adapter+"/the swap script lacks a command", func(t *testing.T) {
			t.Parallel()

			srv := admintest.StartStub(t, false)
			srv.DenyScript(commitScriptStart, "persist")

			store := newStore(t, srv.Addr())
			t.Cleanup(store.Close)

			_, err := segmentadmin.Import(
				t.Context(),
				store,
				vipTarget(),
				aclInput(t, inputABC),
				&segmentadmin.ImportOptions{
					AfterLock:   nil,
					Token:       "",
					Fingerprint: "",
					BatchSize:   0,
					TempTTL:     0,
					LockTTL:     0,
					AllowEmpty:  false,
					Held:        false,
					DryRun:      false,
				},
			)

			require.ErrorIs(t, err, segmentadmin.ErrNoPermission)
			require.ErrorIs(t, err, segmentadmin.ErrSwapUnknown)
			require.NotErrorIs(t, err, segmentadmin.ErrTempGone)
			require.ErrorContains(t, err, "has no permissions to run the 'persist' command")
			assert.Equal(t, 1, srv.Denied(), "the refused swap is sent once")
		})

		t.Run(adapter+"/the unlock script lacks a command", func(t *testing.T) {
			t.Parallel()

			srv := admintest.StartStub(t, false)
			srv.DenyScript(unlockScriptStart, "del")

			store := newStore(t, srv.Addr())
			t.Cleanup(store.Close)

			rep, err := segmentadmin.Import(
				t.Context(),
				store,
				vipTarget(),
				aclInput(t, inputABC),
				&segmentadmin.ImportOptions{
					AfterLock:   nil,
					Token:       "",
					Fingerprint: "",
					BatchSize:   0,
					TempTTL:     0,
					LockTTL:     0,
					AllowEmpty:  false,
					Held:        false,
					DryRun:      false,
				},
			)

			require.NoError(t, err)
			assert.True(t, rep.LockLeft)
			require.ErrorIs(t, rep.LockLeftErr, segmentadmin.ErrNoPermission)
			require.ErrorContains(t, rep.LockLeftErr, "has no permissions to run the 'del' command")

			_, err = segmentadmin.Import(
				t.Context(),
				store,
				vipTarget(),
				aclInput(t, inputAB),
				&segmentadmin.ImportOptions{
					AfterLock:   nil,
					Token:       "",
					Fingerprint: "",
					BatchSize:   0,
					TempTTL:     0,
					LockTTL:     0,
					AllowEmpty:  false,
					Held:        false,
					DryRun:      false,
				},
			)
			require.ErrorIs(t, err, segmentadmin.ErrImportRunning, "the lock the first run left holds until its ttl")
		})
	}
}

func aclInput(t *testing.T, text string) *segmentadmin.Reader {
	t.Helper()

	rd, err := segmentadmin.NewReader(strings.NewReader(text), segmentadmin.ReaderOptions{})
	require.NoError(t, err)

	return rd
}
