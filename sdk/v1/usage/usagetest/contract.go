package usagetest

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
)

// Small numbers of the cases, named so that a case reads as data.
const (
	two         = 2
	three       = 3
	four        = 4
	five        = 5
	seven       = 7
	nine        = 9
	twentyThree = 23
	twentyFive  = 25
	thirty      = 30
	fortyEight  = 48
	fifty       = 50
)

// base is a UTC midnight far from any real clock; the contract only uses instants around it.
func base() time.Time { return time.Date(2099, 6, 15, 0, 0, 0, 0, time.UTC) }

// RunStoreContract runs the behaviour every [usage.Store] must have. newStore returns a fresh, empty store and a
// seeder that writes to it the way the writer does (see [Seeder]). Every case runs in parallel on its own store.
func RunStoreContract(t *testing.T, newStore func(t *testing.T) (usage.Store, Seeder)) {
	t.Helper()

	cases := map[string]func(t *testing.T, store usage.Store, seed Seeder){
		"counts of named keys are zero-filled in order": contractNamedCounts,
		"counts of a whole set hold the keys with data": contractWholeCounts,
		"daily counts":                                  contractDailyCounts,
		"an unknown set is empty":                       contractUnknownSet,
		"last used of named keys and of the whole set":  contractLastUsed,
		"scan lists the flags last used before, by age": contractScan,
		"scan pages with a next offset and a more flag": contractScanPages,
		"flag set names with odd characters stay apart": contractOddNames,
		"last use never moves back":                     contractLastMonotone,
		"a cancelled context is an error":               contractCancelled,
	}

	for name, run := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			store, seed := newStore(t)
			run(t, store, seed)
		})
	}
}

func contractNamedCounts(t *testing.T, store usage.Store, seed Seeder) {
	t.Helper()

	moment := base().Add(nine * hour)
	seed.Add(usage.Flag{FlagSet: "s", Key: "f"}, moment.Add(five*time.Minute), five)
	seed.Add(usage.Flag{FlagSet: "s", Key: "f"}, moment.Add(two*hour), two)
	seed.Add(usage.Flag{FlagSet: "s", Key: "g"}, moment, 1)

	got, err := store.Counts(t.Context(), "s", usage.Hourly, moment, moment.Add(three*hour), []string{"g", "none", "f"})
	require.NoError(t, err)
	require.Len(t, got, three)

	counts := func(series usage.KeySeries) []int64 {
		out := make([]int64, len(series.Buckets))
		for i, b := range series.Buckets {
			out[i] = b.Count
			assert.Equal(t, moment.Add(time.Duration(i)*hour), b.Start.UTC())
		}

		return out
	}

	assert.Equal(t, "g", got[0].Key)
	assert.Equal(t, []int64{1, 0, 0}, counts(got[0]))
	assert.Equal(t, "none", got[1].Key)
	assert.Equal(t, []int64{0, 0, 0}, counts(got[1]))
	assert.Equal(t, "f", got[2].Key)
	assert.Equal(t, []int64{five, 0, two}, counts(got[2]))
}

func contractWholeCounts(t *testing.T, store usage.Store, seed Seeder) {
	t.Helper()

	moment := base().Add(nine * hour)
	seed.Add(usage.Flag{FlagSet: "s", Key: "b"}, moment, two)
	seed.Add(usage.Flag{FlagSet: "s", Key: "a"}, moment.Add(hour), three)
	seed.Add(usage.Flag{FlagSet: "s", Key: "old"}, moment.Add(-fortyEight*hour), nine)

	got, err := store.Counts(t.Context(), "s", usage.Hourly, moment, moment.Add(two*hour), nil)
	require.NoError(t, err)
	require.Len(t, got, two, "only keys with a count in the range, sorted")
	assert.Equal(t, "a", got[0].Key)
	assert.Equal(t, int64(three), got[0].Buckets[1].Count)
	assert.Equal(t, "b", got[1].Key)
	assert.Equal(t, int64(two), got[1].Buckets[0].Count)
}

func contractDailyCounts(t *testing.T, store usage.Store, seed Seeder) {
	t.Helper()

	seed.Add(usage.Flag{FlagSet: "s", Key: "f"}, base().Add(three*hour), four)
	seed.Add(usage.Flag{FlagSet: "s", Key: "f"}, base().Add(twentyThree*hour), 1)
	seed.Add(usage.Flag{FlagSet: "s", Key: "f"}, base().Add(twentyFive*hour), seven)

	got, err := store.Counts(t.Context(), "s", usage.Daily, base(), base().Add(three*day), []string{"f"})
	require.NoError(t, err)
	require.Len(t, got, 1)
	require.Len(t, got[0].Buckets, three)
	assert.Equal(t, int64(five), got[0].Buckets[0].Count)
	assert.Equal(t, int64(seven), got[0].Buckets[1].Count)
	assert.Equal(t, int64(0), got[0].Buckets[2].Count)
	assert.Equal(t, base().Add(day), got[0].Buckets[1].Start.UTC())
}

func contractUnknownSet(t *testing.T, store usage.Store, _ Seeder) {
	t.Helper()

	got, err := store.Counts(t.Context(), "nope", usage.Hourly, base(), base().Add(hour), nil)
	require.NoError(t, err)
	assert.Empty(t, got)

	last, err := store.LastUsed(t.Context(), "nope", nil)
	require.NoError(t, err)
	assert.Empty(t, last)

	page, err := store.Scan(t.Context(), "nope", base(), usage.Page{})
	require.NoError(t, err)
	assert.Empty(t, page.Keys)
	assert.False(t, page.More)
}

func contractLastUsed(t *testing.T, store usage.Store, seed Seeder) {
	t.Helper()

	moment := base().Add(nine*hour + thirty*time.Minute)
	seed.Add(usage.Flag{FlagSet: "s", Key: "b"}, moment, 1)
	seed.Add(usage.Flag{FlagSet: "s", Key: "a"}, moment.Add(hour), 1)

	named, err := store.LastUsed(t.Context(), "s", []string{"b", "ghost", "a"})
	require.NoError(t, err)
	require.Len(t, named, three)
	assert.Equal(t, usage.KeyLastUsed{Key: "b", At: moment, Seen: true}, withUTC(named[0]))
	assert.Equal(t, usage.KeyLastUsed{Key: "ghost"}, named[1])
	assert.Equal(t, usage.KeyLastUsed{Key: "a", At: moment.Add(hour), Seen: true}, withUTC(named[2]))

	whole, err := store.LastUsed(t.Context(), "s", nil)
	require.NoError(t, err)
	require.Len(t, whole, two)
	assert.Equal(t, "a", whole[0].Key)
	assert.Equal(t, "b", whole[1].Key)
}

func withUTC(entry usage.KeyLastUsed) usage.KeyLastUsed {
	entry.At = entry.At.UTC()

	return entry
}

func contractScan(t *testing.T, store usage.Store, seed Seeder) {
	t.Helper()

	seed.Add(usage.Flag{FlagSet: "s", Key: "c"}, base().Add(hour), 1)
	seed.Add(usage.Flag{FlagSet: "s", Key: "a"}, base().Add(two*hour), 1)
	seed.Add(usage.Flag{FlagSet: "s", Key: "b"}, base().Add(two*hour), 1)
	seed.Add(usage.Flag{FlagSet: "s", Key: "late"}, base().Add(nine*hour), 1)

	page, err := store.Scan(t.Context(), "s", base().Add(three*hour), usage.Page{})
	require.NoError(t, err)
	require.Len(t, page.Keys, three)
	assert.Equal(t, []string{"c", "a", "b"}, []string{page.Keys[0].Key, page.Keys[1].Key, page.Keys[2].Key})
	assert.Equal(t, base().Add(hour), page.Keys[0].At.UTC())
	assert.False(t, page.More)

	page, err = store.Scan(t.Context(), "s", base().Add(two*hour), usage.Page{})
	require.NoError(t, err)
	require.Len(t, page.Keys, 1, "the instant itself is not before")
	assert.Equal(t, "c", page.Keys[0].Key)
}

func contractScanPages(t *testing.T, store usage.Store, seed Seeder) {
	t.Helper()

	for i, key := range []string{"a", "b", "c", "d", "e"} {
		seed.Add(usage.Flag{FlagSet: "s", Key: key}, base().Add(time.Duration(i)*hour), 1)
	}

	before := base().Add(day)

	first, err := store.Scan(t.Context(), "s", before, usage.Page{Offset: 0, Limit: two})
	require.NoError(t, err)
	require.Len(t, first.Keys, two)
	assert.True(t, first.More)
	assert.Equal(t, two, first.Next)

	second, err := store.Scan(t.Context(), "s", before, usage.Page{Offset: first.Next, Limit: two})
	require.NoError(t, err)
	assert.Equal(t, []string{"c", "d"}, []string{second.Keys[0].Key, second.Keys[1].Key})
	assert.True(t, second.More)

	last, err := store.Scan(t.Context(), "s", before, usage.Page{Offset: second.Next, Limit: two})
	require.NoError(t, err)
	require.Len(t, last.Keys, 1)
	assert.Equal(t, "e", last.Keys[0].Key)
	assert.False(t, last.More)

	past, err := store.Scan(t.Context(), "s", before, usage.Page{Offset: fifty, Limit: two})
	require.NoError(t, err)
	assert.Empty(t, past.Keys)
	assert.False(t, past.More)
}

func contractOddNames(t *testing.T, store usage.Store, seed Seeder) {
	t.Helper()

	names := []string{"a b", "a:b", "{x}", "}{", "100%", "%7Bx%7D", "ünï", "%"}
	for i, name := range names {
		seed.Add(usage.Flag{FlagSet: name, Key: "f"}, base().Add(hour), int64(i+1))
	}

	for i, name := range names {
		got, err := store.Counts(t.Context(), name, usage.Hourly, base().Add(hour), base().Add(two*hour), nil)
		require.NoError(t, err, name)
		require.Len(t, got, 1, name)
		assert.Equal(t, int64(i+1), got[0].Buckets[0].Count, name)
	}
}

func contractLastMonotone(t *testing.T, store usage.Store, seed Seeder) {
	t.Helper()

	flag := usage.Flag{FlagSet: "s", Key: "f"}
	seed.Add(flag, base().Add(five*hour), 1)
	seed.Add(flag, base().Add(two*hour), 1)

	got, err := store.LastUsed(t.Context(), "s", []string{"f"})
	require.NoError(t, err)
	assert.Equal(t, base().Add(five*hour), got[0].At.UTC())
}

func contractCancelled(t *testing.T, store usage.Store, _ Seeder) {
	t.Helper()

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	_, err := store.Counts(ctx, "s", usage.Hourly, base(), base().Add(hour), nil)
	require.ErrorIs(t, err, context.Canceled)

	_, err = store.LastUsed(ctx, "s", nil)
	require.ErrorIs(t, err, context.Canceled)

	_, err = store.Scan(ctx, "s", base(), usage.Page{})
	require.ErrorIs(t, err, context.Canceled)
}
