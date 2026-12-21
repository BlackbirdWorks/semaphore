package dynamodbstore_test

import (
	"context"
	"embed"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/usagekit/dynamoschema"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/dynamodbstore"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/internal/dynamoitems"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/usagetest"
	"github.com/blackbirdworks/semaphore/testhelpers/fixture"
)

// outerBound is how long a test waits for a read whose own bound did not work.
const outerBound = 5 * time.Second

// hashFlag is a flag key that holds the separator of the sort key.
const hashFlag = "a#b"

//go:embed testdata/fixtures
var fixturesFS embed.FS

// partitionOf is the partition key a rendered query names.
var partitionOf = regexp.MustCompile(`:p="([^"]+)"`)

func TestNew(t *testing.T) {
	t.Parallel()

	tests := []struct {
		client  dynamodbstore.Client
		wantErr error
		name    string
		table   string
	}{
		{name: "nil client", table: "usage", wantErr: dynamodbstore.ErrNilClient},
		{name: "default table", client: &fakeTable{}},
		{name: "named table", client: &fakeTable{}, table: "acme.usage-1_x"},
		{name: "too short", client: &fakeTable{}, table: "ab", wantErr: dynamodbstore.ErrInvalidTable},
		{
			name:    "too long",
			client:  &fakeTable{},
			table:   strings.Repeat("a", 256),
			wantErr: dynamodbstore.ErrInvalidTable,
		},
		{name: "bad character", client: &fakeTable{}, table: "my table", wantErr: dynamodbstore.ErrInvalidTable},
		{name: "bad slash", client: &fakeTable{}, table: "a/b/c", wantErr: dynamodbstore.ErrInvalidTable},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := dynamodbstore.New(tt.client, dynamodbstore.WithTable(tt.table))
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				assert.Nil(t, got)

				return
			}

			require.NoError(t, err)
			assert.NotNil(t, got)
		})
	}
}

// The calls that each read sends: key conditions, filter, index, limit, start key, consistent read, projection.
func TestStore_Calls(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	cursor := store.EncodeCursor(setName, 1000, flagA)

	tests := []struct {
		run func(*dynamodbstore.Store) error
		// render is the text that the fixture holds; the default is every call.
		render   func(*fakeTable) string
		name     string
		wantFile string
		// young reads with the clock of the packed rows (see [countsNow])
		young bool
	}{
		{
			name:     "named hourly counts",
			young:    true,
			wantFile: "counts_named.txt",
			run: func(r *dynamodbstore.Store) error {
				_, err := r.Counts(ctx, setName, store.Hour, hourStart(1), hourStart(3), []string{flagA, flagB})

				return passed(err)
			},
		},
		{
			name:     "whole daily counts",
			wantFile: "counts_whole.txt",
			render:   wholeSample,
			run: func(r *dynamodbstore.Store) error {
				_, err := r.Counts(ctx, setName, store.Day, hourStart(5), hourStart(5).Add(time.Hour), nil)

				return passed(err)
			},
		},
		{name: "named last uses", wantFile: "last_named.txt", run: func(r *dynamodbstore.Store) error {
			_, err := r.LastUsed(ctx, setName, []string{flagA})

			return passed(err)
		}},
		{name: "whole last uses", wantFile: "last_whole.txt", run: func(r *dynamodbstore.Store) error {
			_, err := r.LastUsed(ctx, setName, nil)

			return passed(err)
		}},
		{name: "first scan page", wantFile: "scan_first.txt", run: func(r *dynamodbstore.Store) error {
			_, err := r.Scan(ctx, setName, now(), store.Page{Limit: 2})

			return passed(err)
		}},
		{name: "scan page after a cursor", wantFile: "scan_cursor.txt", run: func(r *dynamodbstore.Store) error {
			_, err := r.Scan(ctx, setName, now(), store.Page{Limit: 2, Cursor: cursor})

			return passed(err)
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fake := &fakeTable{}
			reader := newStore(t, fake)

			if tt.young {
				reader = newCountsStore(t, fake)
			}

			require.NoError(t, tt.run(reader))

			got := fake.rendered()
			if tt.render != nil {
				got = tt.render(fake)
			}

			fixture.Assert(t, fixturesFS, tt.wantFile, got)
		})
	}
}

// wholeSample is two calls of a whole-set read: the one of the shared partition of earlier versions and the one of
// shard 00. The other 255 differ in the partition key only (TestStore_Counts_WholeSetCalls).
func wholeSample(fake *fakeTable) string {
	var picked []string

	for _, call := range fake.sent() {
		if strings.Contains(call, "u1#d#") || strings.Contains(call, dynamoschema.DayPK(setName, hourStart(5), "00")) {
			picked = append(picked, call)
		}
	}

	slices.Sort(picked)

	return strings.Join(picked, "-- next call\n")
}

func counts(series []store.KeySeries) map[string][]int64 {
	out := map[string][]int64{}

	for _, one := range series {
		for _, bucket := range one.Buckets {
			out[one.Key] = append(out[one.Key], bucket.Count)
		}
	}

	return out
}

func TestStore_Counts(t *testing.T) {
	t.Parallel()

	hour1, hour2 := hourBase(setName, hourStart(1)), hourBase(setName, hourStart(2))
	expired := func(it item) item { return withAttr(it, "exp", numAttr("4085294400")) }

	tests := []struct {
		want  map[string][]int64
		name  string
		items []item
		keys  []string
	}{
		{
			name:  "whole set, sorted, zero filled",
			items: []item{bucketItem(hour1, flagB, "2"), bucketItem(hour1, flagA, "5"), bucketItem(hour2, flagA, "3")},
			want:  map[string][]int64{flagA: {5, 3}, flagB: {2, 0}},
		},
		{
			name:  "named keys, a missing one and a repeated one",
			items: []item{bucketItem(hour1, flagA, "5"), bucketItem(hour2, flagA, "3")},
			keys:  []string{flagA, "missing", flagA},
			want:  map[string][]int64{flagA: {5, 3, 5, 3}, "missing": {0, 0}},
		},
		{
			name: "numbers DynamoDB can return for a whole count",
			items: []item{
				bucketItem(
					hour1,
					"plain",
					"42",
				),
				bucketItem(hour2, "plain", "1.0"),
				bucketItem(hour1, "exponent", "1E+3"),
				bucketItem(
					hour2,
					"exponent",
					"10E-1",
				),
				bucketItem(hour1, "plus", "+7"),
				bucketItem(hour1, "zero", "0.000"),
				bucketItem(hour1, "max", "9223372036854775807"),
			},
			want: map[string][]int64{
				"plain": {42, 1}, "exponent": {1000, 1}, "plus": {7, 0}, "zero": {0, 0},
				"max": {9223372036854775807, 0},
			},
		},
		{
			name: "items the exporter cannot have written are skipped",
			items: []item{
				bucketItem(
					hour1,
					flagA,
					"1",
				),
				bucketItem(hour1, "fraction", "1.5"),
				bucketItem(hour1, "negative", "-3"),
				bucketItem(hour1, "huge", "9223372036854775808"),
				bucketItem(hour1, "exp-big", "1E+400"),
				bucketItem(hour1, "text", "abc"),
				bucketItem(hour1, "empty", ""),
				bucketItem(hour1, "twodots", "1.2.3"),
				bucketItem(hour1, "half", "5E-1"),
				bucketItem(hour1, "deep", "1E-30"),
				bucketItem(hour1, "sign", "--1"),
				packed(hour1, "string-n", writerA, strAttr("1")),
				withAttr(bucketItem(hour1, "no-map", "1"), "c", nil),
				withAttr(bucketItem(hour1, "map-is-a-number", "1"), "c", numAttr("1")),
				withAttr(bucketItem(hour1, "exp-string", "1"), "exp", strAttr("4085380800")),
				bucketItem(hour1, "", "1"),
				bucketItem(hour1, "bad\xffutf8", "1"),
				bucketItem(hour1, strings.Repeat("k", dynamoschema.MaxFlagBytes+1), "1"),
				bucketItem(hourBase("other", hourStart(1)), "foreign", "9"),
			},
			want: map[string][]int64{flagA: {1, 0}},
		},
		{
			name: "expiry is exact: an item at its expiry is gone, one second before it is not",
			items: []item{
				expired(
					bucketItem(hour1, "gone", "1"),
				),
				withAttr(bucketItem(hour1, "late", "2"), "exp", numAttr("4085294401")),
				withAttr(bucketItem(hour1, "forever", "3"), "exp", nil),
			},
			want: map[string][]int64{"late": {2, 0}, "forever": {3, 0}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assertCounts(t, newStore(t, &fakeTable{items: tt.items, page: 2}), tt.items, tt.keys, tt.want)
		})
	}
}

// assertCounts reads the two hours: the whole flag set when no keys are named, and then every flag of the items asked
// for by name, which must give the same answer, with a zero series for the ones that are not held.
func assertCounts(t *testing.T, reader *dynamodbstore.Store, items []item, keys []string, want map[string][]int64) {
	t.Helper()

	if keys == nil {
		whole, err := reader.Counts(t.Context(), setName, store.Hour, hourStart(1), hourStart(3), nil)
		require.NoError(t, err)
		assert.Equal(t, want, counts(whole))

		want = map[string][]int64{"absent": {0, 0}}

		for _, held := range items {
			//nolint:errcheck // optional type assertion in test fake or helper
			entries, _ := held["c"].(*types.AttributeValueMemberM)
			if entries == nil {
				continue
			}

			for flag := range entries.Value {
				if !dynamoschema.HoldableFlag(flag) {
					continue
				}

				want[flag] = []int64{0, 0}
				if series, ok := counts(whole)[flag]; ok {
					want[flag] = series
				}
			}
		}

		keys = slices.Sorted(maps.Keys(want))
	}

	named, err := reader.Counts(t.Context(), setName, store.Hour, hourStart(1), hourStart(3), keys)
	require.NoError(t, err)
	assert.Equal(t, want, counts(named))
}

func TestStore_Counts_DaysAndChunks(t *testing.T) {
	t.Parallel()

	t.Run("daily buckets read the day partition", func(t *testing.T) {
		t.Parallel()

		day := hourStart(0)
		fake := &fakeTable{items: []item{bucketItem(dayBase(setName, day), flagA, "4")}}

		got, err := newCountsStore(t, fake).Counts(t.Context(), setName, store.Day, day, day.Add(24*time.Hour), nil)
		require.NoError(t, err)
		assert.Equal(t, map[string][]int64{flagA: {4}}, counts(got))
	})

	chunks := []struct {
		name      string
		keys      int
		hours     int
		wantCalls int
	}{
		// the shared counters of earlier versions are one batch get for each hundred keys; the counters of the writers are
		// one query for each shard that holds a named key and each hour (the keys of "flag-000" to "flag-NNN" hash to
		// wantShards shards)
		{name: "up to a hundred keys is one batch get", keys: 100, hours: 1, wantCalls: 1 + wantShards(100)},
		{name: "a hundred and one is two", keys: 101, hours: 1, wantCalls: 2 + wantShards(101)},
		{name: "keys of several hours share chunks", keys: 60, hours: 2, wantCalls: 2 + 2*wantShards(60)},
		{name: "three chunks", keys: 250, hours: 1, wantCalls: 3 + wantShards(250)},
	}

	for _, tt := range chunks {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			keys := make([]string, tt.keys)
			for i := range keys {
				keys[i] = fmt.Sprintf("flag-%03d", i)
			}

			fake := &fakeTable{items: []item{bucketItem(hourBase(setName, hourStart(1)), "flag-007", "9")}}
			got, err := newCountsStore(t, fake).
				Counts(t.Context(), setName, store.Hour, hourStart(1), hourStart(1+tt.hours), keys)
			require.NoError(t, err)
			require.Len(t, got, tt.keys)
			assert.Equal(t, int64(9), got[7].Buckets[0].Count)
			assert.Len(t, fake.calls, tt.wantCalls, "no chunk is over 100 keys: the fake refuses it")
		})
	}

	t.Run("unprocessed keys are sent again", func(t *testing.T) {
		t.Parallel()

		fake := &fakeTable{
			items: []item{legacyItem(dynamoschema.LegacyHourPK(setName, hourStart(1)), flagB, "6")},
			leave: func(_, keys int) int {
				if keys == 2 {
					return keys - 1
				}

				return 0
			},
		}

		got, err := newCountsStore(
			t,
			fake,
		).Counts(t.Context(), setName, store.Hour, hourStart(1), hourStart(2), []string{flagA, flagB})
		require.NoError(t, err)
		assert.Equal(t, map[string][]int64{flagA: {0}, flagB: {6}}, counts(got))
		assert.Len(t, fake.calls, 2+2, "two batch gets and a query for each shard of a key")
	})

	t.Run("a remainder that stays unprocessed fails the read", func(t *testing.T) {
		t.Parallel()

		fake := &fakeTable{leave: func(_, keys int) int { return keys }}

		_, err := newCountsStore(
			t,
			fake,
		).Counts(t.Context(), setName, store.Hour, hourStart(1), hourStart(2), []string{flagA})
		require.ErrorIs(t, err, store.ErrUnavailable)
		assert.Len(t, fake.calls, 6+1, "bounded rounds, and the query of the key")
	})

	t.Run("a cancelled context ends the pause between rounds", func(t *testing.T) {
		t.Parallel()

		ctx, cancel := context.WithCancel(t.Context())
		fake := &fakeTable{leave: func(_, keys int) int { return keys }}
		fake.before = func(int, string) error {
			cancel()

			return nil
		}

		_, err := newCountsStore(t, fake).Counts(ctx, setName, store.Hour, hourStart(1), hourStart(2), []string{flagA})
		require.ErrorIs(t, err, context.Canceled)
	})
}

func TestStore_Counts_Arguments(t *testing.T) {
	t.Parallel()

	tests := []struct {
		from     time.Time
		until    time.Time
		wantErr  error
		name     string
		set      string
		res      store.Granularity
		wantCall bool
	}{
		{
			name:    "unknown granularity",
			set:     setName,
			res:     9,
			from:    hourStart(1),
			until:   hourStart(2),
			wantErr: store.ErrInvalidGranularity,
		},
		{
			name:    "empty period",
			set:     setName,
			res:     store.Hour,
			from:    hourStart(1),
			until:   hourStart(1),
			wantErr: store.ErrInvalidPeriod,
		},
		{
			name:    "reversed period",
			set:     setName,
			res:     store.Hour,
			from:    hourStart(2),
			until:   hourStart(1),
			wantErr: store.ErrInvalidPeriod,
		},
		{
			name:  "a flag set that cannot be stored is read as empty, with no call",
			set:   "bad\xff",
			res:   store.Hour,
			from:  hourStart(1),
			until: hourStart(2),
		},
		{
			name:     "a good flag set queries",
			set:      setName,
			res:      store.Hour,
			from:     hourStart(1),
			until:    hourStart(2),
			wantCall: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fake := &fakeTable{}
			_, err := newCountsStore(t, fake).Counts(t.Context(), tt.set, tt.res, tt.from, tt.until, nil)

			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}

			assert.Equal(t, tt.wantCall, len(fake.calls) > 0)
		})
	}
}

func lastCounts(got []store.KeyLastUsed) map[string]int64 {
	out := map[string]int64{}

	for _, one := range got {
		if one.Seen {
			out[one.Key] = one.At.Unix()
		}
	}

	return out
}

func TestStore_LastUsed(t *testing.T) {
	t.Parallel()

	good := lastItem(setName, flagA, 1000)
	wrongGSK := withAttr(lastItem(setName, "wrong-gsk", 1000), "gsk", strAttr("00000000000000000999#wrong-gsk"))

	tests := []struct {
		want  map[string]int64
		name  string
		items []item
	}{
		{
			name: "last uses, expired and foreign items left out",
			items: []item{
				good, lastItem(setName, flagB, 2000), lastItem("other", "foreign", 5),
				withAttr(lastItem(setName, "gone", 1), "exp", numAttr("4085294400")),
				withAttr(lastItem(setName, "later", 7), "exp", numAttr(farFuture)),
				wrongGSK,
				withAttr(lastItem(setName, "wrong-gpk", 1000), "gpk", strAttr("u1#last#other")),
				withAttr(lastItem(setName, "no-gsk", 1000), "gsk", nil),
				withAttr(lastItem(setName, "string-at", 1000), "at", strAttr("1000")),
				withAttr(lastItem(setName, "negative", 1000), "at", numAttr("-1")),
				withAttr(lastItem(setName, "fraction", 1000), "at", numAttr("1000.5")),
				withAttr(lastItem(setName, "exp-text", 1), "exp", strAttr("x")),
				withAttr(lastItem(setName, "whole-float", 1000), "at", numAttr("1.000E+3")),
			},
			want: map[string]int64{flagA: 1000, flagB: 2000, "later": 7, "whole-float": 1000},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fake := &fakeTable{items: tt.items, page: 3}
			reader := newStore(t, fake)

			whole, err := reader.LastUsed(t.Context(), setName, nil)
			require.NoError(t, err)
			assert.Equal(t, tt.want, lastCounts(whole))

			keys := []string{flagB, "absent", flagA, flagB, "gone", "later"}
			named, err := reader.LastUsed(t.Context(), setName, keys)
			require.NoError(t, err)
			require.Len(t, named, len(keys))

			for i, one := range named {
				assert.Equal(t, keys[i], one.Key)
				_, seen := tt.want[one.Key]
				assert.Equal(t, seen, one.Seen, one.Key)

				if seen {
					assert.Equal(t, time.Unix(tt.want[one.Key], 0).UTC(), one.At)
				}
			}
		})
	}

	t.Run("a flag set that cannot be stored has no last use", func(t *testing.T) {
		t.Parallel()

		fake := &fakeTable{}
		got, err := newStore(t, fake).LastUsed(t.Context(), "bad\xff", []string{flagA})
		require.NoError(t, err)
		assert.False(t, got[0].Seen)
		assert.Empty(t, fake.calls)
	})
}

// scanItems is seven valid entries (three of them share a second) and five that a scan must skip.
func scanItems() []item {
	return []item{
		lastItem(setName, "x", 50), lastItem(setName, flagB, 100), lastItem(setName, flagA, 100),
		lastItem(setName, "c", 100), lastItem(setName, "d", 200), lastItem(setName, "e", 300),
		lastItem(setName, "after", 400),
		withAttr(lastItem(setName, "expired", 150), "exp", numAttr("4085294400")),
		withAttr(lastItem(setName, "wrong-gsk", 120), "gsk", strAttr("00000000000000000121#wrong-gsk")),
		withAttr(lastItem(setName, "string-at", 130), "at", strAttr("130")),
		withAttr(lastItem(setName, "zzz-text-exp", 140), "exp", strAttr("later")),
		lastItem("other", "foreign", 90),
	}
}

func scanAll(t *testing.T, reader *dynamodbstore.Store, before time.Time, size int) ([]string, int) {
	t.Helper()

	var (
		keys   []string
		cursor string
		pages  int
	)

	for range 100 {
		page, err := reader.Scan(t.Context(), setName, before, store.Page{Limit: size, Cursor: cursor})
		require.NoError(t, err)

		pages++

		for _, one := range page.Keys {
			assert.True(t, one.Seen)
			keys = append(keys, fmt.Sprintf("%s@%d", one.Key, one.At.Unix()))
		}

		if page.Next == "" {
			return keys, pages
		}

		cursor = page.Next
	}

	require.Fail(t, "the scan does not end")

	return nil, 0
}

func TestStore_Scan(t *testing.T) {
	t.Parallel()

	want := []string{"x@50", "a@100", "b@100", "c@100", "d@200", "e@300"}

	for _, size := range []int{1, 2, 4, 6, 7, 1000} {
		t.Run(fmt.Sprintf("pages of %d: every entry once, in order of last use and key", size), func(t *testing.T) {
			t.Parallel()

			reader := newStore(t, &fakeTable{items: scanItems()})
			got, pages := scanAll(t, reader, time.Unix(350, 0), size)
			assert.Equal(t, want, got)
			assert.Equal(t, (len(want)+size-1)/size, pages)
		})
	}

	t.Run("a long run of skipped entries costs rounds, not pages", func(t *testing.T) {
		t.Parallel()

		items := make([]item, 0, 3001)
		items = append(items, lastItem(setName, "valid", 5000))

		for i := range 3000 {
			items = append(
				items,
				withAttr(lastItem(setName, fmt.Sprintf("junk-%04d", i), int64(i+1)), "exp", numAttr("1")),
			)
		}

		fake := &fakeTable{items: items}
		page, err := newStore(t, fake).Scan(t.Context(), setName, time.Unix(9000, 0), store.Page{Limit: 1})
		require.NoError(t, err)
		require.Len(t, page.Keys, 1)
		assert.Equal(t, "valid", page.Keys[0].Key)
		assert.Empty(t, page.Next)
		assert.Less(t, len(fake.calls), 20)
	})

	t.Run("a range that never ends fails after the bound on rounds", func(t *testing.T) {
		t.Parallel()

		fake := &fakeTable{stuck: true}
		_, err := newStore(t, fake).Scan(t.Context(), setName, time.Unix(350, 0), store.Page{})
		require.ErrorIs(t, err, store.ErrUnexpectedReply)
		assert.Len(t, fake.calls, 1000)
	})

	t.Run("an instant before the epoch or a cursor past the instant holds nothing", func(t *testing.T) {
		t.Parallel()

		fake := &fakeTable{items: scanItems()}
		reader := newStore(t, fake)

		page, err := reader.Scan(t.Context(), setName, time.Unix(-5, 0), store.Page{})
		require.NoError(t, err)
		assert.Empty(t, page.Keys)

		page, err = reader.Scan(
			t.Context(),
			setName,
			time.Unix(100, 0),
			store.Page{Cursor: store.EncodeCursor(setName, 100, "a")},
		)
		require.NoError(t, err)
		assert.Empty(t, page.Keys)
		assert.Empty(t, fake.calls)
	})

	t.Run("a flag set that cannot be stored has no entries", func(t *testing.T) {
		t.Parallel()

		page, err := newStore(t, &fakeTable{}).Scan(t.Context(), "bad\xff", time.Unix(350, 0), store.Page{})
		require.NoError(t, err)
		assert.Empty(t, page.Keys)
	})

	badPages := []struct {
		name string
		page store.Page
	}{
		{name: "negative limit", page: store.Page{Limit: -1}},
		{name: "not a cursor", page: store.Page{Cursor: "!!"}},
		{name: "cursor of another flag set", page: store.Page{Cursor: store.EncodeCursor("other", 100, "a")}},
		{name: "cursor longer than the bound", page: store.Page{Cursor: strings.Repeat("A", store.MaxCursorLen+1)}},
		{name: "cursor with an empty key", page: store.Page{Cursor: store.EncodeCursor(setName, 100, "")}},
		{
			name: "cursor with a key that is not valid UTF-8",
			page: store.Page{Cursor: store.EncodeCursor(setName, 100, "\xff")},
		},
	}

	for _, tt := range badPages {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fake := &fakeTable{items: scanItems()}
			_, err := newStore(t, fake).Scan(t.Context(), setName, time.Unix(350, 0), tt.page)
			require.ErrorIs(t, err, store.ErrInvalidPage)
			assert.Empty(t, fake.calls)
		})
	}
}

func TestStore_Errors(t *testing.T) {
	t.Parallel()

	reads := map[string]func(*dynamodbstore.Store) error{
		"named counts": func(r *dynamodbstore.Store) error {
			_, err := r.Counts(context.Background(), setName, store.Hour, hourStart(1), hourStart(2), []string{flagA})

			return passed(err)
		},
		"whole counts": func(r *dynamodbstore.Store) error {
			_, err := r.Counts(context.Background(), setName, store.Hour, hourStart(1), hourStart(2), nil)

			return passed(err)
		},
		"named last": func(r *dynamodbstore.Store) error {
			_, err := r.LastUsed(context.Background(), setName, []string{flagA})

			return passed(err)
		},
		"whole last": func(r *dynamodbstore.Store) error {
			_, err := r.LastUsed(context.Background(), setName, nil)

			return passed(err)
		},
		"scan": func(r *dynamodbstore.Store) error {
			_, err := r.Scan(context.Background(), setName, now(), store.Page{})

			return passed(err)
		},
	}

	failures := []struct {
		fail     error
		wantIs   error
		name     string
		wantCode string
	}{
		{
			name:     "denied",
			fail:     hostile("AccessDeniedException"),
			wantIs:   store.ErrReplied,
			wantCode: "AccessDeniedException",
		},
		{
			name:     "no table",
			fail:     hostile("ResourceNotFoundException"),
			wantIs:   store.ErrReplied,
			wantCode: "ResourceNotFoundException",
		},
		{name: "a code that is no token", fail: hostile("secret host: x"), wantIs: store.ErrUnexpectedReply},
		{
			name:   "refused connection",
			fail:   errRefused,
			wantIs: store.ErrUnavailable,
		},
		{name: "deadline", fail: fmt.Errorf("op: %w", context.DeadlineExceeded), wantIs: context.DeadlineExceeded},
		{name: "cancelled", fail: fmt.Errorf("op: %w", context.Canceled), wantIs: context.Canceled},
	}

	for readName, read := range reads {
		for _, tt := range failures {
			t.Run(readName+" "+tt.name, func(t *testing.T) {
				t.Parallel()

				fake := &fakeTable{before: func(int, string) error { return tt.fail }}
				err := read(newStore(t, fake))
				require.ErrorIs(t, err, tt.wantIs)

				for _, secret := range []string{"secret", tableName, "AKIA", "8000"} {
					assert.NotContains(t, err.Error(), secret)
				}

				if tt.wantCode != "" {
					code, ok := store.ReplyCode(err)
					assert.True(t, ok)
					assert.Equal(t, tt.wantCode, code)
				}
			})
		}

		t.Run(readName+" empty answer", func(t *testing.T) {
			t.Parallel()

			require.ErrorIs(t, read(newStore(t, &fakeTable{nilOut: true})), store.ErrUnexpectedReply)
		})
	}

	for readName, read := range reads {
		t.Run(readName+" a call that panics is the error of the read", func(t *testing.T) {
			t.Parallel()

			err := read(newStore(t, &fakeTable{boom: true}))
			require.ErrorIs(t, err, store.ErrUnexpectedReply)
			assert.NotContains(t, err.Error(), "client crashed")
		})
	}
}

func TestStore_WithReadTimeout(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr error
		name    string
		timeout time.Duration
	}{
		{
			name:    "a bound ends a read that the service holds",
			timeout: 20 * time.Millisecond,
			wantErr: context.DeadlineExceeded,
		},
		{name: "the caller's context still ends it with no bound", wantErr: context.Canceled},
	}

	reads := map[string]func(context.Context, *dynamodbstore.Store) error{
		"counts": func(ctx context.Context, r *dynamodbstore.Store) error {
			_, err := r.Counts(ctx, setName, store.Hour, hourStart(1), hourStart(5), []string{flagA})

			return passed(err)
		},
		"whole counts": func(ctx context.Context, r *dynamodbstore.Store) error {
			_, err := r.Counts(ctx, setName, store.Hour, hourStart(1), hourStart(5), nil)

			return passed(err)
		},
		"last": func(ctx context.Context, r *dynamodbstore.Store) error {
			_, err := r.LastUsed(ctx, setName, nil)

			return passed(err)
		},
		"scan": func(ctx context.Context, r *dynamodbstore.Store) error {
			_, err := r.Scan(ctx, setName, now(), store.Page{})

			return passed(err)
		},
	}

	for _, tt := range tests {
		for name, read := range reads {
			t.Run(tt.name+" "+name, func(t *testing.T) {
				t.Parallel()

				ctx, cancel := context.WithCancel(t.Context())

				if tt.timeout == 0 {
					time.AfterFunc(10*time.Millisecond, cancel)
				} else {
					// a read without a working bound ends here, with a failure, not at the test timeout
					ctx, cancel = context.WithTimeout(t.Context(), outerBound)
				}

				defer cancel()

				reader := newStore(t, &fakeTable{block: true}, dynamodbstore.WithReadTimeout(tt.timeout))
				require.ErrorIs(t, read(ctx, reader), tt.wantErr)

				if tt.timeout > 0 {
					require.NoError(t, ctx.Err(), "the read ended by the outer bound: the read timeout did not work")
				}
			})
		}
	}

	t.Run("a negative bound is no bound, a nil clock keeps the default", func(t *testing.T) {
		t.Parallel()

		reader, err := dynamodbstore.New(
			&fakeTable{},
			dynamodbstore.WithReadTimeout(-time.Second),
			dynamodbstore.WithNow(nil),
		)
		require.NoError(t, err)

		_, err = reader.LastUsed(t.Context(), setName, nil)
		require.NoError(t, err)
	})
}

// the shared contract of every store, on the in-memory table that the seeder fills as the exporter does.
func TestStore_Contract(t *testing.T) {
	t.Parallel()

	cfg := usagetest.Config{MaxKeyBytes: dynamoschema.MaxFlagBytes}

	usagetest.RunStoreContractWith(t, cfg, func(t *testing.T) (usage.Store, usagetest.Seeder) {
		t.Helper()

		fake := &fakeTable{page: 3}
		reader, err := dynamodbstore.New(fake, dynamodbstore.WithTable(tableName), dynamodbstore.WithNow(now))
		require.NoError(t, err)

		return reader, fake
	})
}

// wantShards is the number of shards that the keys "flag-000" to "flag-<n-1>" hash to: a read of named keys sends one
// query for each of them and each hour.
func wantShards(n int) int {
	shards := map[string]bool{}
	for i := range n {
		shards[dynamoschema.Shard(fmt.Sprintf("flag-%03d", i))] = true
	}

	return len(shards)
}

// The count of a flag in a bucket is the sum of the totals of its writers and of the shared item of earlier versions;
// two flags of one writer and shard share an item, and a writer with several parts is summed too.
func TestStore_Counts_SumsWriters(t *testing.T) {
	t.Parallel()

	hour1 := hourBase(setName, hourStart(1))
	legacy1 := dynamoschema.LegacyHourPK(setName, hourStart(1))

	two := packed(hour1, flagA, writerA, numAttr("5"))
	// a second entry in the item of a flag: the reader sums every entry of the maps of the partition it reads
	entries, ok := two["c"].(*types.AttributeValueMemberM)
	require.True(t, ok)

	entries.Value["sibling"] = numAttr("4")
	part := packed(hour1, flagA, writerA, numAttr("3"))
	part["sk"] = strAttr(dynamoschema.CounterSK(writerA, 1))

	fake := &fakeTable{items: []item{
		two,
		writerItem(hour1, hashFlag, writerA, "1000"),
		writerItem(hour1, flagA, writerB, "7"),
		part,
		legacyItem(legacy1, flagA, "100"),
		writerItem(hour1, flagB, writerB, "2"),
		// not counters of a writer: a shared item of earlier versions in a partition of the writers has no map
		legacyItem(hour1+dynamoschema.Shard(flagA), flagA, "9999"),
	}}

	tests := []struct {
		want map[string][]int64
		name string
		keys []string
	}{
		{
			name: "whole set", want: map[string][]int64{flagA: {115}, hashFlag: {1000}, flagB: {2}, "sibling": {4}},
		},
		{
			name: "named keys",
			keys: []string{flagA, hashFlag},
			want: map[string][]int64{flagA: {115}, hashFlag: {1000}},
		},
		{
			name: "one named key does not return the others of its shard",
			keys: []string{hashFlag},
			want: map[string][]int64{hashFlag: {1000}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := newCountsStore(
				t,
				fake,
			).Counts(t.Context(), setName, store.Hour, hourStart(1), hourStart(2), tt.keys)
			require.NoError(t, err)
			assert.Equal(t, tt.want, counts(got))
		})
	}
}

// A bucket read pages through the items of all writers: the total does not depend on the page size.
func TestStore_Counts_Pages(t *testing.T) {
	t.Parallel()

	hour1 := hourBase(setName, hourStart(1))
	fake := &fakeTable{page: 3}

	for i := range 10 {
		writer := fmt.Sprintf("%024x%08x", i, 0)
		fake.items = append(fake.items, writerItem(hour1, flagA, writer, "2"))
	}

	got, err := newCountsStore(t, fake).Counts(t.Context(), setName, store.Hour, hourStart(1), hourStart(2), nil)
	require.NoError(t, err)
	assert.Equal(t, map[string][]int64{flagA: {20}}, counts(got))
}

// The whole flag set of one bucket is the 256 shard partitions, one query each, and equals the reads of its flags.
func TestStore_Counts_WholeSetEqualsFlags(t *testing.T) {
	t.Parallel()

	hour1 := hourBase(setName, hourStart(1))
	fake := &fakeTable{}
	want := map[string][]int64{}

	for i := range 300 {
		flag := fmt.Sprintf("flag-%03d", i)
		fake.items = append(fake.items, writerItem(hour1, flag, writerA, strconv.Itoa(i+1)),
			writerItem(hour1, flag, writerB, "1"))
		want[flag] = []int64{int64(i + 2)}
	}

	reader := newCountsStore(t, fake)

	whole, err := reader.Counts(t.Context(), setName, store.Hour, hourStart(1), hourStart(2), nil)
	require.NoError(t, err)
	assert.Equal(t, want, counts(whole))
	assert.Len(t, fake.calls, dynamoschema.Shards+1, "one query for each shard and one for the shared partition")

	for flag, series := range want {
		one, readErr := reader.Counts(t.Context(), setName, store.Hour, hourStart(1), hourStart(2), []string{flag})
		require.NoError(t, readErr)
		assert.Equal(t, map[string][]int64{flag: series}, counts(one))
	}
}

// A read of the whole flag set of one bucket is 257 queries (256 shards and the shared partition of earlier versions),
// all the same but for the partition key, and at most 32 of them are in flight at once. The fake holds each call until
// 32 are in flight, so a serial read never reaches the barrier (its context ends: the read fails), and a read with no
// bound is seen in the peak.
func TestStore_Counts_WholeSetCalls(t *testing.T) {
	t.Parallel()

	tests := []struct {
		from        time.Time
		to          time.Time
		name        string
		res         store.Granularity
		wantBuckets int
	}{
		{name: "one hour", res: store.Hour, from: hourStart(1), to: hourStart(2), wantBuckets: 1},
		{name: "three days", res: store.Day, from: hourStart(5), to: hourStart(5).Add(48 * time.Hour), wantBuckets: 3},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fake := &fakeTable{barrier: 32, reached: make(chan struct{})}
			ctx, cancel := context.WithTimeout(t.Context(), outerBound)

			t.Cleanup(cancel)

			_, err := newCountsStore(t, fake).Counts(ctx, setName, tt.res, tt.from, tt.to, nil)
			require.NoError(t, err)

			calls := fake.sent()
			assert.Len(t, calls, tt.wantBuckets*(dynamoschema.Shards+1))
			assert.Equal(t, int32(32), fake.peak.Load(), "32 at once: not serial, not unbounded")

			// every call but the partition key is the same
			shapes := map[string]int{}
			partitions := map[string]int{}

			for _, call := range calls {
				partition := partitionOf.FindStringSubmatch(call)
				require.Len(t, partition, 2)

				partitions[partition[1]]++
				shapes[strings.ReplaceAll(call, partition[1], "<partition>")]++
			}

			assert.Len(t, partitions, len(calls), "no partition is read twice")
			assert.Len(t, shapes, 1, "the calls of all buckets differ in the partition key only")
		})
	}
}

// The partitions of one bucket are the 256 shards (dynamoschema.ShardNames) and the shared partition.
func TestStore_Counts_WholeSetPartitions(t *testing.T) {
	t.Parallel()

	fake := &fakeTable{}
	_, err := newCountsStore(t, fake).Counts(t.Context(), setName, store.Day, hourStart(5), hourStart(6), nil)
	require.NoError(t, err)

	want := make([]string, 0, dynamoschema.Shards+1)
	want = append(want, dynamoschema.LegacyDayPK(setName, hourStart(5)))

	for _, shard := range dynamoschema.ShardNames() {
		want = append(want, dynamoschema.DayPK(setName, hourStart(5), shard))
	}

	calls := fake.sent()
	got := make([]string, 0, len(calls))

	for _, call := range calls {
		got = append(got, partitionOf.FindStringSubmatch(call)[1])
	}

	assert.ElementsMatch(t, want, got)
}

// One failing call ends the whole read with its error (no partial answer), and a cancelled context stops the rest of
// the calls.
func TestStore_Counts_WholeSetStops(t *testing.T) {
	t.Parallel()

	t.Run("a failing call fails the read", func(t *testing.T) {
		t.Parallel()

		fake := &fakeTable{before: func(n int, _ string) error {
			if n == 100 {
				return hostile("AccessDeniedException")
			}

			return nil
		}}

		_, err := newCountsStore(t, fake).Counts(t.Context(), setName, store.Hour, hourStart(1), hourStart(2), nil)
		require.ErrorIs(t, err, store.ErrReplied)

		code, ok := store.ReplyCode(err)
		assert.True(t, ok)
		assert.Equal(t, "AccessDeniedException", code)
	})

	t.Run("cancellation stops the read", func(t *testing.T) {
		t.Parallel()

		ctx, cancel := context.WithCancel(t.Context())

		var (
			fake     *fakeTable
			atCancel atomic.Int64
		)

		fake = &fakeTable{before: func(n int, _ string) error {
			if n == 40 {
				cancel()
				// The 40th call is counted when it starts, and the other calls go on while this goroutine is between
				// that count and the cancel, so the calls at the cancel are counted after the cancel has returned:
				// from then on every check of the context sees it.
				atCancel.Store(int64(len(fake.sent())))
			}

			return nil
		}}

		_, err := newCountsStore(t, fake).Counts(ctx, setName, store.Hour, hourStart(1), hourStart(2), nil)
		require.ErrorIs(t, err, context.Canceled)

		// Counts has returned, so no task is left and the count is final. After the cancel is visible no task starts
		// and no task makes a second call, so only the tasks that held a slot at that moment can still call: one call
		// each, and the task that cancelled has made its call already.
		assert.LessOrEqual(t, int64(len(fake.sent())), atCancel.Load()+dynamoitems.MaxParallel-1,
			"after the cancel only the calls already in flight arrive")
	})
}
