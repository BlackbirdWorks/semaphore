package valkeystore_test

import (
	"fmt"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	valkeygo "github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/internal/usagekit/layout"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/valkeystore"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/usagetest"
	"github.com/blackbirdworks/semaphore/testhelpers/valkeyfake"
)

// seeder writes what the exporter writes: hour and day buckets, and the last use with GT.
type seeder struct {
	tb     testing.TB
	client valkeygo.Client
	keys   layout.Layout
}

func (s seeder) Add(flag usage.Flag, moment time.Time, count int64) {
	s.tb.Helper()

	hourKey, dayKey := s.keys.HourBucket(flag.FlagSet, moment).Key, s.keys.DayBucket(flag.FlagSet, moment).Key
	b := s.client.B()

	for _, res := range s.client.DoMulti(s.tb.Context(),
		b.Hincrby().Key(hourKey).Field(flag.Key).Increment(count).Build(),
		b.Hincrby().Key(dayKey).Field(flag.Key).Increment(count).Build(),
		b.Zadd().Key(s.keys.LastKey(flag.FlagSet)).Gt().ScoreMember().ScoreMember(float64(moment.Unix()), flag.Key).Build(),
	) {
		require.NoError(s.tb, res.Error())
	}
}

// failed passes the error of a call under test on, wrapped, so that a table of calls can return it.
func failed(err error) error {
	if err != nil {
		return fmt.Errorf("call: %w", err)
	}

	return nil
}

// fakeServer is a fake Valkey server and a client of it.
type fakeServer struct {
	store  *valkeyfake.Store
	client valkeygo.Client
}

func newFake(t *testing.T) fakeServer {
	t.Helper()

	fake := valkeyfake.Start(t, now)

	client, err := valkeygo.NewClient(valkeygo.ClientOption{
		InitAddress: []string{fake.Addr()}, DisableCache: true, DisableRetry: true, ForceSingleClient: true,
	})
	require.NoError(t, err)
	t.Cleanup(client.Close)

	return fakeServer{store: fake, client: client}
}

func newStore(t *testing.T) (*valkeystore.Store, seeder) {
	t.Helper()

	client := newFake(t).client

	store, err := valkeystore.New(client)
	require.NoError(t, err)

	keys, err := layout.New("")
	require.NoError(t, err)

	return store, seeder{tb: t, client: client, keys: keys}
}

func TestStore_Contract(t *testing.T) {
	t.Parallel()

	usagetest.RunStoreContract(t, func(t *testing.T) (usage.Store, usagetest.Seeder) {
		t.Helper()

		store, seed := newStore(t)

		return store, seed
	})
}

func TestNew_Refuses(t *testing.T) {
	t.Parallel()

	client := newFake(t).client

	_, err := valkeystore.New(nil)
	require.ErrorIs(t, err, valkeystore.ErrNilClient)

	_, err = valkeystore.New(client, valkeystore.WithKeyPrefix("a{b"))
	require.ErrorIs(t, err, layout.ErrInvalidKeyPrefix)
}

func TestStore_Prefix(t *testing.T) {
	t.Parallel()

	client := newFake(t).client

	store, err := valkeystore.New(client, valkeystore.WithKeyPrefix("other:prefix"))
	require.NoError(t, err)

	keys, err := layout.New("other:prefix")
	require.NoError(t, err)

	moment := day(nowDay-1, 9)
	seeder{tb: t, client: client, keys: keys}.Add(usage.Flag{FlagSet: "s", Key: "f"}, moment, 4)

	got, err := store.Counts(t.Context(), "s", usage.Hour, moment, moment.Add(time.Hour), []string{"f"})
	require.NoError(t, err)
	assert.Equal(t, int64(4), got[0].Buckets[0].Count)

	plain, err := valkeystore.New(client)
	require.NoError(t, err)

	got, err = plain.Counts(t.Context(), "s", usage.Hour, moment, moment.Add(time.Hour), []string{"f"})
	require.NoError(t, err)
	assert.Zero(t, got[0].Buckets[0].Count, "another prefix is another store")

	defaults, err := layout.New(valkeystore.DefaultKeyPrefix)
	require.NoError(t, err)

	seeder{tb: t, client: client, keys: defaults}.Add(usage.Flag{FlagSet: "s", Key: "d"}, moment, 6)

	named, err := valkeystore.New(client, valkeystore.WithKeyPrefix(valkeystore.DefaultKeyPrefix))
	require.NoError(t, err)

	for label, reader := range map[string]*valkeystore.Store{"no prefix": plain, "the default prefix, named": named} {
		got, err = reader.Counts(t.Context(), "s", usage.Hour, moment, moment.Add(time.Hour), []string{"d"})
		require.NoError(t, err)
		assert.Equal(t, int64(6), got[0].Buckets[0].Count, label)
	}
}

func TestStore_BadResolution(t *testing.T) {
	t.Parallel()

	store, _ := newStore(t)
	moment := day(nowDay-1, 9)

	_, err := store.Counts(t.Context(), "s", usage.Granularity(9), moment, moment.Add(time.Hour), nil)
	require.ErrorIs(t, err, valkeystore.ErrBadResolution)
}

func TestStore_Big(t *testing.T) {
	t.Parallel()

	store, seed := newStore(t)
	moment := day(nowDay-1, 0)

	// more flags than one HMGET chunk and more buckets than one scan window
	const flags = 1100

	keys := make([]string, flags)
	for i := range flags {
		keys[i] = "flag-" + strconv.Itoa(1000+i)
		seed.Add(usage.Flag{FlagSet: "big", Key: keys[i]}, moment.Add(time.Duration(i%40)*time.Hour), 1)
	}

	named, err := store.Counts(t.Context(), "big", usage.Hour, moment, moment.Add(40*time.Hour), keys)
	require.NoError(t, err)
	require.Len(t, named, flags)

	whole, err := store.Counts(t.Context(), "big", usage.Hour, moment, moment.Add(40*time.Hour), nil)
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

	moment := day(nowDay-1, 9)

	calls := map[string]func(store usage.Store) error{
		"counts named": func(s usage.Store) error {
			_, err := s.Counts(t.Context(), "s", usage.Hour, moment, moment.Add(time.Hour), []string{"f"})

			return failed(err)
		},
		"counts whole": func(s usage.Store) error {
			dayStart := moment.Truncate(24 * time.Hour)
			_, err := s.Counts(t.Context(), "s", usage.Day, dayStart, dayStart.Add(24*time.Hour), nil)

			return failed(err)
		},
		"last named": func(s usage.Store) error {
			_, err := s.LastUsed(t.Context(), "s", []string{"f"})

			return failed(err)
		},
		"last whole": func(s usage.Store) error {
			_, err := s.LastUsed(t.Context(), "s", nil)

			return failed(err)
		},
		"scan": func(s usage.Store) error {
			_, err := s.Scan(t.Context(), "s", moment, usage.Page{})

			return failed(err)
		},
	}

	for name, call := range calls {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			server := newFake(t)
			store, err := valkeystore.New(server.client)
			require.NoError(t, err)

			server.store.Inject(valkeyfake.FaultError, 0)
			assert.Error(t, call(store))
		})
	}
}
