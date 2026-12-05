package valkey_test

import (
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	valkeygo "github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
	adapter "github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/valkey"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/layout"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/usagetest"
	"github.com/blackbirdworks/semaphore/testhelpers/valkeyfake"
)

// seeder writes what the exporter writes: hour and day buckets, and the last use with GT.
type seeder struct {
	tb     testing.TB
	client valkeygo.Client
	keys   layout.Layout
}

func (s seeder) Add(flag usage.Flag, at time.Time, count int64) {
	s.tb.Helper()

	hourKey, dayKey := s.keys.HourBucket(flag.FlagSet, at).Key, s.keys.DayBucket(flag.FlagSet, at).Key
	b := s.client.B()

	for _, res := range s.client.DoMulti(s.tb.Context(),
		b.Hincrby().Key(hourKey).Field(flag.Key).Increment(count).Build(),
		b.Hincrby().Key(dayKey).Field(flag.Key).Increment(count).Build(),
		b.Zadd().Key(s.keys.LastKey(flag.FlagSet)).Gt().ScoreMember().ScoreMember(float64(at.Unix()), flag.Key).Build(),
	) {
		require.NoError(s.tb, res.Error())
	}
}

func newFake(t *testing.T) (*valkeyfake.Store, valkeygo.Client) {
	t.Helper()

	fake := valkeyfake.Start(t, func() time.Time { return time.Date(2099, 6, 16, 12, 0, 0, 0, time.UTC) })

	client, err := valkeygo.NewClient(valkeygo.ClientOption{
		InitAddress: []string{fake.Addr()}, DisableCache: true, DisableRetry: true, ForceSingleClient: true,
	})
	require.NoError(t, err)
	t.Cleanup(client.Close)

	return fake, client
}

func newStore(t *testing.T) (usage.Store, usagetest.Seeder) {
	t.Helper()

	_, client := newFake(t)

	store, err := adapter.New(client, "")
	require.NoError(t, err)

	keys, err := layout.New("")
	require.NoError(t, err)

	return store, seeder{tb: t, client: client, keys: keys}
}

func TestStore_Contract(t *testing.T) {
	t.Parallel()

	usagetest.RunStoreContract(t, newStore)
}

func TestNew_Refuses(t *testing.T) {
	t.Parallel()

	_, client := newFake(t)

	_, err := adapter.New(nil, "")
	require.ErrorIs(t, err, adapter.ErrNilClient)

	_, err = adapter.New(client, "a{b")
	require.ErrorIs(t, err, layout.ErrBadPrefix)
}

func TestStore_Prefix(t *testing.T) {
	t.Parallel()

	_, client := newFake(t)

	store, err := adapter.New(client, "other:prefix")
	require.NoError(t, err)

	keys, err := layout.New("other:prefix")
	require.NoError(t, err)

	at := time.Date(2099, 6, 15, 9, 0, 0, 0, time.UTC)
	seeder{tb: t, client: client, keys: keys}.Add(usage.Flag{FlagSet: "s", Key: "f"}, at, 4)

	got, err := store.Counts(t.Context(), "s", usage.Hourly, at, at.Add(time.Hour), []string{"f"})
	require.NoError(t, err)
	assert.Equal(t, int64(4), got[0].Buckets[0].Count)

	plain, err := adapter.New(client, "")
	require.NoError(t, err)

	got, err = plain.Counts(t.Context(), "s", usage.Hourly, at, at.Add(time.Hour), []string{"f"})
	require.NoError(t, err)
	assert.Zero(t, got[0].Buckets[0].Count, "another prefix is another store")
}

func TestStore_BadResolution(t *testing.T) {
	t.Parallel()

	store, _ := newStore(t)
	at := time.Date(2099, 6, 15, 9, 0, 0, 0, time.UTC)

	_, err := store.Counts(t.Context(), "s", usage.Resolution(9), at, at.Add(time.Hour), nil)
	require.ErrorIs(t, err, adapter.ErrBadResolution)
}

func TestStore_Big(t *testing.T) {
	t.Parallel()

	store, seed := newStore(t)
	at := time.Date(2099, 6, 15, 0, 0, 0, 0, time.UTC)

	// more flags than one HMGET chunk and more buckets than one scan window
	const flags = 1100

	keys := make([]string, flags)
	for i := range flags {
		keys[i] = "flag-" + strconv.Itoa(1000+i)
		seed.Add(usage.Flag{FlagSet: "big", Key: keys[i]}, at.Add(time.Duration(i%40)*time.Hour), 1)
	}

	named, err := store.Counts(t.Context(), "big", usage.Hourly, at, at.Add(40*time.Hour), keys)
	require.NoError(t, err)
	require.Len(t, named, flags)

	whole, err := store.Counts(t.Context(), "big", usage.Hourly, at, at.Add(40*time.Hour), nil)
	require.NoError(t, err)
	assert.Equal(t, named, whole, "the named and whole-set reads agree")

	last, err := store.LastUsed(t.Context(), "big", keys)
	require.NoError(t, err)
	require.Len(t, last, flags)

	all, err := store.LastUsed(t.Context(), "big", nil)
	require.NoError(t, err)
	assert.Len(t, all, flags)
}

func TestStore_StoreFaults(t *testing.T) {
	t.Parallel()

	at := time.Date(2099, 6, 15, 9, 0, 0, 0, time.UTC)

	calls := map[string]func(store usage.Store) error{
		"counts named": func(s usage.Store) error {
			_, err := s.Counts(t.Context(), "s", usage.Hourly, at, at.Add(time.Hour), []string{"f"})

			return err
		},
		"counts whole": func(s usage.Store) error {
			_, err := s.Counts(t.Context(), "s", usage.Daily, at.Truncate(24*time.Hour), at.Add(24*time.Hour), nil)

			return err
		},
		"last named": func(s usage.Store) error { _, err := s.LastUsed(t.Context(), "s", []string{"f"}); return err },
		"last whole": func(s usage.Store) error { _, err := s.LastUsed(t.Context(), "s", nil); return err },
		"scan":       func(s usage.Store) error { _, err := s.Scan(t.Context(), "s", at, usage.Page{}); return err },
	}

	for name, call := range calls {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			fake, client := newFake(t)
			store, err := adapter.New(client, "")
			require.NoError(t, err)

			fake.Inject(valkeyfake.FaultError, 0)
			assert.Error(t, call(store))
		})
	}
}
