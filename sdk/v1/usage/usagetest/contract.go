package usagetest

import (
	"context"
	"fmt"
	"math"
	"slices"
	"strings"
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

	subSecond     = 900 * time.Millisecond
	halfSecond    = 500 * time.Millisecond
	offsetSeconds = 5*3600 + 1800
)

// base is a UTC midnight far from any real clock; the contract only uses instants around it.
func base() time.Time { return time.Date(2099, 6, 15, 0, 0, 0, 0, time.UTC) }

// DefaultMaxKeyBytes is the longest flag key that a store must hold unless [Config] says less: the flag-file bound.
const DefaultMaxKeyBytes = 1024

// Config tells the contract what a store can hold.
type Config struct {
	// MaxKeyBytes is the longest flag key the store holds; zero means [DefaultMaxKeyBytes].
	MaxKeyBytes int
}

// RunStoreContract runs the behaviour every [usage.Store] must have. newStore returns a fresh, empty store and a
// seeder that writes to it the way the writer does (see [Seeder]). Every case runs in parallel on its own store.
func RunStoreContract(t *testing.T, newStore func(t *testing.T) (usage.Store, Seeder)) {
	t.Helper()

	RunStoreContractWith(t, Config{}, newStore)
}

// RunStoreContractWith is [RunStoreContract] for a store with the limits of cfg.
func RunStoreContractWith(t *testing.T, cfg Config, newStore func(t *testing.T) (usage.Store, Seeder)) {
	t.Helper()

	longest := cfg.MaxKeyBytes
	if longest <= 0 {
		longest = DefaultMaxKeyBytes
	}

	cases := map[string]func(t *testing.T, store usage.Store, seed Seeder){
		"counts of named keys are zero-filled in order": contractNamedCounts,
		"counts of a whole set hold the keys with data": contractWholeCounts,
		"daily counts":                                   contractDailyCounts,
		"an unknown set is empty":                        contractUnknownSet,
		"last used of named keys and of the whole set":   contractLastUsed,
		"scan lists the flags last used before, by age":  contractScan,
		"scan pages by cursor":                           contractScanPages,
		"scan pages are stable under writes":             contractScanStable,
		"scan ties across a page edge":                   contractScanTies,
		"scan pages through ties far larger than a page": contractScanManyTies,
		"scan limit default, maximum and negative":       contractScanLimits,
		"scan with a malformed cursor":                   contractScanBadCursor,
		"paging over the longest storable keys": func(t *testing.T, store usage.Store, seed Seeder) {
			t.Helper()

			contractScanLongestKeys(t, store, seed, longest)
		},
		"last uses have second precision":               contractSecondPrecision,
		"counts bounds are rounded outward in UTC":      contractUnalignedBounds,
		"counts of a period that is not forward":        contractBackwardPeriod,
		"nil and empty keys mean every key":             contractEmptyKeys,
		"more than 1,000 keys and 32 buckets":           contractManyKeys,
		"flag set names with odd characters stay apart": contractOddNames,
		"keys come back in bytewise order":              contractByteOrder,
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

	got, err := store.Counts(t.Context(), "s", usage.Hour, moment, moment.Add(three*hour), []string{"g", "none", "f"})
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

	got, err := store.Counts(t.Context(), "s", usage.Hour, moment, moment.Add(two*hour), nil)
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

	got, err := store.Counts(t.Context(), "s", usage.Day, base(), base().Add(three*day), []string{"f"})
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

	got, err := store.Counts(t.Context(), "nope", usage.Hour, base(), base().Add(hour), nil)
	require.NoError(t, err)
	assert.Empty(t, got)

	last, err := store.LastUsed(t.Context(), "nope", nil)
	require.NoError(t, err)
	assert.Empty(t, last)

	page, err := store.Scan(t.Context(), "nope", base(), usage.Page{})
	require.NoError(t, err)
	assert.Empty(t, page.Keys)
	assert.Empty(t, page.Next)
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
	assert.Empty(t, page.Next)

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

	first, err := store.Scan(t.Context(), "s", before, usage.Page{Limit: two})
	require.NoError(t, err)
	require.Len(t, first.Keys, two)
	assert.NotEmpty(t, first.Next)

	second, err := store.Scan(t.Context(), "s", before, usage.Page{Cursor: first.Next, Limit: two})
	require.NoError(t, err)
	require.Len(t, second.Keys, two)
	assert.Equal(t, []string{"c", "d"}, []string{second.Keys[0].Key, second.Keys[1].Key})
	assert.NotEmpty(t, second.Next)

	last, err := store.Scan(t.Context(), "s", before, usage.Page{Cursor: second.Next, Limit: two})
	require.NoError(t, err)
	require.Len(t, last.Keys, 1)
	assert.Equal(t, "e", last.Keys[0].Key)
	assert.Empty(t, last.Next, "no cursor after the last page")

	exact, err := store.Scan(t.Context(), "s", before, usage.Page{Limit: five})
	require.NoError(t, err)
	assert.Len(t, exact.Keys, five)
	assert.Empty(t, exact.Next, "a page that holds the whole list has no next")
}

// contractScanStable: a flag that is used (so it leaves the list) or added between two pages moves no other entry.
func contractScanStable(t *testing.T, store usage.Store, seed Seeder) {
	t.Helper()

	for i, key := range []string{"a", "b", "c", "d", "e", "f"} {
		seed.Add(usage.Flag{FlagSet: "s", Key: key}, base().Add(time.Duration(i)*hour), 1)
	}

	before := base().Add(twentyThree * hour)

	first, err := store.Scan(t.Context(), "s", before, usage.Page{Limit: three})
	require.NoError(t, err)
	assert.Equal(t, []string{"a", "b", "c"}, keysOf(first))

	// "a" and "b" are used again (they leave the list), and a flag older than the cursor appears.
	seed.Add(usage.Flag{FlagSet: "s", Key: "a"}, base().Add(twentyThree*hour), 1)
	seed.Add(usage.Flag{FlagSet: "s", Key: "b"}, base().Add(twentyThree*hour), 1)
	seed.Add(usage.Flag{FlagSet: "s", Key: "aa"}, base(), 1)

	second, err := store.Scan(t.Context(), "s", before, usage.Page{Cursor: first.Next, Limit: three})
	require.NoError(t, err)
	assert.Equal(t, []string{"d", "e", "f"}, keysOf(second), "no entry after the cursor is skipped or repeated")
	assert.Empty(t, second.Next)
}

// contractScanTies: many flags share one second, and a page edge falls inside the tie.
func contractScanTies(t *testing.T, store usage.Store, seed Seeder) {
	t.Helper()

	keys := []string{"k0", "k1", "k2", "k3", "k4", "k5", "k6"}
	want := append(slices.Clone(keys), "z")

	for _, key := range keys {
		seed.Add(usage.Flag{FlagSet: "s", Key: key}, base().Add(hour), 1)
	}

	seed.Add(usage.Flag{FlagSet: "s", Key: "z"}, base().Add(two*hour), 1)

	var got []string

	page := usage.Page{Limit: three}
	for range keys {
		res, err := store.Scan(t.Context(), "s", base().Add(day), page)
		require.NoError(t, err)

		got = append(got, keysOf(res)...)
		if res.Next == "" {
			break
		}

		page.Cursor = res.Next
	}

	assert.Equal(t, want, got)
}

// Sizes of the many-ties row: ties far larger than a page.
const (
	manyTies          = 5000
	manyTiesLimit     = 100
	pagesBeforeWrites = 5
	tooLongCursor     = 4096 // far above store.MaxCursorLen
	earlyTie          = 200
	lateTie           = 3000
)

// contractScanManyTies: 5,000 flags share one second (a whole flag set first used in one flush), pages of 100, and
// writes between the pages. Every flag that stays stale and sorts after the cursor comes back exactly once, in order.
func contractScanManyTies(t *testing.T, store usage.Store, seed Seeder) {
	t.Helper()

	name := func(i int) string { return fmt.Sprintf("t%04d", i) }

	for i := range manyTies {
		seed.Add(usage.Flag{FlagSet: "s", Key: name(i)}, base().Add(hour), 1)
	}

	before := base().Add(twentyThree * hour)

	var got []string

	page := usage.Page{Limit: manyTiesLimit}

	for pageNo := 1; ; pageNo++ {
		res, err := store.Scan(t.Context(), "s", before, page)
		require.NoError(t, err)

		got = append(got, keysOf(res)...)
		if res.Next == "" {
			break
		}

		page.Cursor = res.Next

		if pageNo == pagesBeforeWrites {
			// a returned flag and a flag ahead are used again (they leave the list), one flag appears behind the
			// cursor and one ahead of the whole tie; the cursor flag itself is used again too.
			seed.Add(usage.Flag{FlagSet: "s", Key: name(manyTiesLimit*pagesBeforeWrites - 1)}, before, 1)
			seed.Add(usage.Flag{FlagSet: "s", Key: name(earlyTie)}, before, 1)
			seed.Add(usage.Flag{FlagSet: "s", Key: name(lateTie)}, before, 1)
			seed.Add(usage.Flag{FlagSet: "s", Key: "a0"}, base().Add(hour), 1)
			seed.Add(usage.Flag{FlagSet: "s", Key: "u0"}, base().Add(hour), 1)
		}
	}

	var want []string

	for i := range manyTies {
		if i != lateTie { // 200 and the cursor flag were returned before they were used again
			want = append(want, name(i))
		}
	}

	assert.Equal(t, append(want, "u0"), got)
}

func keysOf(page usage.KeyPage) []string {
	out := make([]string, len(page.Keys))
	for i, entry := range page.Keys {
		out[i] = entry.Key
	}

	return out
}

// contractScanLimits: Limit zero is the default size, a larger one is clamped, a negative one is refused.
func contractScanLimits(t *testing.T, store usage.Store, seed Seeder) {
	t.Helper()

	total := usage.MaxPageLimit + three
	for i := range total {
		seed.Add(usage.Flag{FlagSet: "s", Key: fmt.Sprintf("k%05d", i)}, base().Add(hour), 1)
	}

	before := base().Add(day)

	def, err := store.Scan(t.Context(), "s", before, usage.Page{})
	require.NoError(t, err)
	assert.Len(t, def.Keys, usage.DefaultPageLimit)
	assert.NotEmpty(t, def.Next)

	big, err := store.Scan(t.Context(), "s", before, usage.Page{Limit: math.MaxInt})
	require.NoError(t, err)
	assert.Len(t, big.Keys, usage.MaxPageLimit, "a larger limit is clamped")
	assert.NotEmpty(t, big.Next)

	rest, err := store.Scan(t.Context(), "s", before, usage.Page{Cursor: big.Next, Limit: math.MaxInt})
	require.NoError(t, err)
	assert.Len(t, rest.Keys, three)
	assert.Empty(t, rest.Next)

	_, err = store.Scan(t.Context(), "s", before, usage.Page{Limit: -1})
	require.ErrorIs(t, err, usage.ErrInvalidPage)
}

func contractScanBadCursor(t *testing.T, store usage.Store, seed Seeder) {
	t.Helper()

	for i := range three {
		seed.Add(usage.Flag{FlagSet: "other", Key: fmt.Sprintf("k%d", i)}, base().Add(hour), 1)
	}

	foreign, err := store.Scan(t.Context(), "other", base().Add(day), usage.Page{Limit: 1})
	require.NoError(t, err)
	require.NotEmpty(t, foreign.Next)

	cursors := []string{
		"50", "%%%", "bm9zZXA", "bm9wZTprZXk",
		foreign.Next,                       // made for another flag set
		strings.Repeat("a", tooLongCursor), // longer than any cursor of a store
	}

	for _, cursor := range cursors {
		_, err = store.Scan(t.Context(), "s", base(), usage.Page{Cursor: cursor})
		require.ErrorIs(t, err, usage.ErrInvalidPage, cursor)
	}
}

// contractScanLongestKeys: keys of the longest length the store holds, pages of one: every Next is accepted by the
// next call and the pages together hold exactly the keys.
func contractScanLongestKeys(t *testing.T, store usage.Store, seed Seeder, longest int) {
	t.Helper()

	const numbered = 2 // the key starts with two digits, so that the keys differ and sort in order

	want := make([]string, 0, three)

	for i := range three {
		key := fmt.Sprintf("%02d", i) + strings.Repeat("k", longest-numbered)
		want = append(want, key)
		seed.Add(usage.Flag{FlagSet: "s", Key: key}, base().Add(hour), 1)
	}

	var got []string

	page := usage.Page{Limit: 1}

	for range three + 1 {
		res, err := store.Scan(t.Context(), "s", base().Add(day), page)
		require.NoError(t, err)

		got = append(got, keysOf(res)...)
		if res.Next == "" {
			break
		}

		page.Cursor = res.Next
	}

	assert.Equal(t, want, got)
}

// contractSecondPrecision: last uses are whole seconds in every store, and "before" is cut to the second.
func contractSecondPrecision(t *testing.T, store usage.Store, seed Seeder) {
	t.Helper()

	moment := base().Add(hour + 10*time.Second)
	seed.Add(usage.Flag{FlagSet: "s", Key: "f"}, moment.Add(subSecond), 1)

	got, err := store.LastUsed(t.Context(), "s", []string{"f"})
	require.NoError(t, err)
	assert.True(t, moment.Equal(got[0].At), "sub-second part cut off: %s", got[0].At)

	page, err := store.Scan(t.Context(), "s", moment.Add(halfSecond), usage.Page{})
	require.NoError(t, err)
	assert.Empty(t, page.Keys, "before is cut to the second: use at S is not before S.5")

	page, err = store.Scan(t.Context(), "s", moment.Add(time.Second), usage.Page{})
	require.NoError(t, err)
	assert.Equal(t, []string{"f"}, keysOf(page))
}

// contractUnalignedBounds: bounds in any zone and off the bucket edge are rounded outward to whole buckets.
func contractUnalignedBounds(t *testing.T, store usage.Store, seed Seeder) {
	t.Helper()

	seed.Add(usage.Flag{FlagSet: "s", Key: "f"}, base().Add(hour+time.Minute), two)

	zone := time.FixedZone("plus5h30", offsetSeconds)
	from := base().Add(hour + 20*time.Minute).In(zone)
	until := base().Add(hour + 40*time.Minute).In(zone)

	got, err := store.Counts(t.Context(), "s", usage.Hour, from, until, []string{"f"})
	require.NoError(t, err)
	require.Len(t, got[0].Buckets, 1)
	assert.Equal(t, base().Add(hour), got[0].Buckets[0].Start.UTC(), "from is rounded down")
	assert.Equal(t, int64(two), got[0].Buckets[0].Count)

	got, err = store.Counts(t.Context(), "s", usage.Day, from, until, nil)
	require.NoError(t, err)
	require.Len(t, got, 1)
	require.Len(t, got[0].Buckets, 1)
	assert.Equal(t, base(), got[0].Buckets[0].Start.UTC(), "a day starts at UTC midnight")
}

// contractBackwardPeriod: a period whose until is not after from is ErrInvalidPeriod, as the client answers.
func contractBackwardPeriod(t *testing.T, store usage.Store, _ Seeder) {
	t.Helper()

	for _, until := range []time.Time{base().Add(-3 * hour), base()} {
		_, err := store.Counts(t.Context(), "s", usage.Hour, base(), until, nil)
		require.ErrorIs(t, err, usage.ErrInvalidPeriod)
	}
}

// contractEmptyKeys: nil and an empty list of keys both mean every key; a named list means exactly those.
func contractEmptyKeys(t *testing.T, store usage.Store, seed Seeder) {
	t.Helper()

	seed.Add(usage.Flag{FlagSet: "s", Key: "f"}, base().Add(hour), 1)

	for _, keys := range [][]string{nil, {}} {
		got, err := store.Counts(t.Context(), "s", usage.Hour, base().Add(hour), base().Add(two*hour), keys)
		require.NoError(t, err)
		require.Len(t, got, 1)

		last, err := store.LastUsed(t.Context(), "s", keys)
		require.NoError(t, err)
		require.Len(t, last, 1)
	}
}

// contractManyKeys: more keys than one command carries (1,000), and more buckets than one scan window (32).
func contractManyKeys(t *testing.T, store usage.Store, seed Seeder) {
	t.Helper()

	const keyCount = 1100

	keys := make([]string, keyCount)
	for i := range keys {
		keys[i] = fmt.Sprintf("k%04d", i)
		seed.Add(usage.Flag{FlagSet: "s", Key: keys[i]}, base().Add(hour), int64(i+1))
	}

	got, err := store.Counts(t.Context(), "s", usage.Hour, base().Add(hour), base().Add(two*hour), keys)
	require.NoError(t, err)
	require.Len(t, got, keyCount)

	for i, series := range got {
		require.Equal(t, keys[i], series.Key)
		require.Equal(t, int64(i+1), series.Buckets[0].Count, series.Key)
	}

	last, err := store.LastUsed(t.Context(), "s", keys)
	require.NoError(t, err)
	require.Len(t, last, keyCount)

	for _, entry := range last {
		require.True(t, entry.Seen, entry.Key)
	}

	whole, err := store.Counts(t.Context(), "s", usage.Hour, base(), base().Add(fifty*hour), nil)
	require.NoError(t, err)
	require.Len(t, whole, keyCount)
	require.Len(t, whole[0].Buckets, fifty, "more buckets than one scan window")
	assert.Equal(t, int64(1), whole[0].Buckets[1].Count)
}

func contractOddNames(t *testing.T, store usage.Store, seed Seeder) {
	t.Helper()

	names := []string{"a b", "a:b", "{x}", "}{", "100%", "%7Bx%7D", "ünï", "%"}
	for i, name := range names {
		seed.Add(usage.Flag{FlagSet: name, Key: "f"}, base().Add(hour), int64(i+1))
	}

	for i, name := range names {
		got, err := store.Counts(t.Context(), name, usage.Hour, base().Add(hour), base().Add(two*hour), nil)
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

	_, err := store.Counts(ctx, "s", usage.Hour, base(), base().Add(hour), nil)
	require.ErrorIs(t, err, context.Canceled)

	_, err = store.LastUsed(ctx, "s", nil)
	require.ErrorIs(t, err, context.Canceled)

	_, err = store.Scan(ctx, "s", base(), usage.Page{})
	require.ErrorIs(t, err, context.Canceled)
}

// contractByteOrder: keys come back in the order of their bytes (UTF-8), never in that of a locale: the capitals before
// the underscore before the lower case letters, and a name with a non-ASCII letter last. A locale collation puts "a"
// before "B" and "_x" first, so a store that sorts in the database with the collation of a column fails here. The
// keys share one second, so the order of a page is the tie break by key, and the cursor must compare the same way.
func contractByteOrder(t *testing.T, store usage.Store, seed Seeder) {
	t.Helper()

	want := []string{"B", "Z", "_x", "a", "\u00e9"}

	for _, key := range []string{"a", "\u00e9", "Z", "_x", "B"} {
		seed.Add(usage.Flag{FlagSet: "s", Key: key}, base().Add(hour), 1)
	}

	whole, err := store.LastUsed(t.Context(), "s", nil)
	require.NoError(t, err)

	last := make([]string, len(whole))
	for i, entry := range whole {
		last[i] = entry.Key
	}

	assert.Equal(t, want, last, "last use of a whole set")

	counts, err := store.Counts(t.Context(), "s", usage.Hour, base().Add(hour), base().Add(two*hour), nil)
	require.NoError(t, err)

	counted := make([]string, len(counts))
	for i, series := range counts {
		counted[i] = series.Key
	}

	assert.Equal(t, want, counted, "counts of a whole set")

	var scanned []string

	page := usage.Page{Limit: two}
	for range want {
		res, scanErr := store.Scan(t.Context(), "s", base().Add(day), page)
		require.NoError(t, scanErr)

		scanned = append(scanned, keysOf(res)...)
		if res.Next == "" {
			break
		}

		page.Cursor = res.Next
	}

	assert.Equal(t, want, scanned, "scan, in pages of two")
}
