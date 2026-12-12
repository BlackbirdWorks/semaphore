package mongostore_test

import (
	"context"
	"fmt"
	"math"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver/topology"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/mongostore"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
	"github.com/blackbirdworks/semaphore/testhelpers/fixture"
)

// The find method of the database of the driver is what DatabaseFind wraps.
var _ = mongostore.DatabaseFind

func TestNew(t *testing.T) {
	t.Parallel()

	find := newStub().Find

	tests := []struct {
		find    mongostore.FindFunc
		wantErr error
		name    string
		prefix  string
	}{
		{name: "default prefix", find: find},
		{name: "a prefix", find: find, prefix: "acme_usage_9"},
		{name: "the longest prefix", find: find, prefix: fmt.Sprintf("%0183d", 1)},
		{
			name:    "a prefix one too long",
			find:    find,
			prefix:  fmt.Sprintf("%0184d", 1),
			wantErr: mongostore.ErrInvalidKeyPrefix,
		},
		{name: "a dash", find: find, prefix: "a-b", wantErr: mongostore.ErrInvalidKeyPrefix},
		{name: "a dot", find: find, prefix: "a.b", wantErr: mongostore.ErrInvalidKeyPrefix},
		{name: "no find function", wantErr: mongostore.ErrNilClient},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			reader, err := mongostore.New(tt.find, mongostore.WithKeyPrefix(tt.prefix))
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				assert.Nil(t, reader)

				return
			}

			require.NoError(t, err)
			assert.NotNil(t, reader)
		})
	}

	assert.Nil(t, mongostore.DatabaseFind(nil))

	_, err := mongostore.New(mongostore.DatabaseFind(nil))
	require.ErrorIs(t, err, mongostore.ErrNilClient)
	assert.Equal(t, "semaphore_usage", mongostore.DefaultKeyPrefix)
}

func TestWithNow(t *testing.T) {
	t.Parallel()

	fake := newStub()
	reader, err := mongostore.New(fake.Find, mongostore.WithNow(nil))
	require.NoError(t, err)

	_, err = reader.LastUsed(t.Context(), flagSetName, nil)
	require.NoError(t, err)
	require.Len(t, fake.calls, 1)
	assert.Contains(t, ext(t, fake.calls[0].filter), "$date", "a nil clock leaves the default: the filter has a time")
}

// The finds of every read, with the key paths in the _id, the expiry rule and the helper indexes' order, as golden
// files.
func TestStore_Queries(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	cursor := store.EncodeCursor(flagSetName, 1_000, flagA)

	tests := []struct {
		run      func(reader *mongostore.Store) error
		name     string
		wantFile string
	}{
		{name: "named hourly counts", wantFile: "counts_named.txt", run: func(r *mongostore.Store) error {
			_, err := r.Counts(ctx, flagSetName, store.Hour, hourStart(1), hourStart(3), []string{flagA, flagB})

			return passed(err)
		}},
		{name: "whole daily counts", wantFile: "counts_whole.txt", run: func(r *mongostore.Store) error {
			_, err := r.Counts(ctx, flagSetName, store.Day, hourStart(5), hourStart(5).Add(48*time.Hour), nil)

			return passed(err)
		}},
		{name: "named last uses", wantFile: "last_named.txt", run: func(r *mongostore.Store) error {
			_, err := r.LastUsed(ctx, flagSetName, []string{flagA})

			return passed(err)
		}},
		{name: "whole last uses", wantFile: "last_whole.txt", run: func(r *mongostore.Store) error {
			_, err := r.LastUsed(ctx, flagSetName, nil)

			return passed(err)
		}},
		{name: "first scan page", wantFile: "scan_first.txt", run: func(r *mongostore.Store) error {
			_, err := r.Scan(ctx, flagSetName, at(), store.Page{Limit: 2})

			return passed(err)
		}},
		{name: "scan page after a cursor", wantFile: "scan_cursor.txt", run: func(r *mongostore.Store) error {
			_, err := r.Scan(ctx, flagSetName, at(), store.Page{Limit: 2, Cursor: cursor})

			return passed(err)
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fake := newStub()
			require.NoError(t, tt.run(newStore(t, fake)))
			fixture.Assert(t, fixturesFS, tt.wantFile, render(t, fake.calls))
		})
	}
}

func TestStore_Counts(t *testing.T) {
	t.Parallel()

	start := func(h int) int64 { return hourStart(h).Unix() }
	zeros := func(key string) store.KeySeries {
		return store.KeySeries{Key: key, Buckets: []store.Bucket{{Start: hourStart(1)}, {Start: hourStart(2)}}}
	}
	series := func(key string, first, second int64) store.KeySeries {
		return store.KeySeries{Key: key, Buckets: []store.Bucket{
			{Start: hourStart(1), Count: first}, {Start: hourStart(2), Count: second},
		}}
	}

	tests := []struct {
		name       string
		keys       []string
		docs       []any
		wantSeries []store.KeySeries
	}{
		{
			name:       "named keys are zero filled",
			keys:       []string{flagA, flagB},
			wantSeries: []store.KeySeries{zeros(flagA), zeros(flagB)},
		},
		{
			name: "whole set in key order, counts of one bucket add up",
			docs: []any{
				bucket("h", start(2), flagB, int64(4)),
				bucket("h", start(1), flagA, int32(2)),
				bucket("h", start(1), flagA, int32(3)),
			},
			wantSeries: []store.KeySeries{series(flagA, 5, 0), series(flagB, 0, 4)},
		},
		{
			name: "documents of another range, resolution or key are no count",
			keys: []string{flagA},
			docs: []any{
				bucket("h", start(3), flagA, int64(9)),
				bucket("d", start(1), flagA, int64(9)),
				bucket("h", start(1)+1, flagA, int64(9)),
				bucket("h", start(1), "bad\xffkey", int64(9)),
				bucket("h", start(2), flagA, int64(1)),
			},
			wantSeries: []store.KeySeries{series(flagA, 0, 1)},
		},
		{name: "a poison flag set is empty", keys: []string{flagA}, wantSeries: []store.KeySeries{zeros(flagA)}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fake := newStub(reply{docs: tt.docs})
			flagSet := flagSetName

			if tt.name == "a poison flag set is empty" {
				flagSet = "bad\xffset"
			}

			got, err := newStore(t, fake).Counts(t.Context(), flagSet, store.Hour, hourStart(1), hourStart(3), tt.keys)
			require.NoError(t, err)
			assert.Equal(t, tt.wantSeries, got)

			if flagSet != flagSetName {
				assert.Empty(t, fake.calls, "a name that is never stored is answered without a query")
			}
		})
	}
}

func TestStore_LastUsed(t *testing.T) {
	t.Parallel()

	used := time.Unix(5_000, 0).UTC()

	tests := []struct {
		name     string
		keys     []string
		docs     []any
		wantLast []store.KeyLastUsed
	}{
		{
			name: "named keys keep their order, unseen ones are not seen",
			keys: []string{flagB, flagA, "bad\xff"},
			docs: []any{lastDoc(flagA, int64(5_000))},
			wantLast: []store.KeyLastUsed{
				{Key: flagB}, {Key: flagA, At: used, Seen: true}, {Key: "bad\xff"},
			},
		},
		{
			name: "the whole set is sorted, a 32-bit integer is read, a poison key is left out",
			docs: []any{
				lastDoc(flagB, int32(5_000)), lastDoc(flagA, int64(5_000)),
				lastDoc("bad\xff", int64(1)),
			},
			wantLast: []store.KeyLastUsed{{Key: flagA, At: used, Seen: true}, {Key: flagB, At: used, Seen: true}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := newStore(t, newStub(reply{docs: tt.docs})).LastUsed(t.Context(), flagSetName, tt.keys)
			require.NoError(t, err)
			assert.Equal(t, tt.wantLast, got)
		})
	}
}

// A document that the exporter could not have written is skipped by every read, with no error and with the good
// documents beside it still read: one stray document does not make the usage unreadable.
func TestStore_ForeignDocuments(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	goodBucket := bucket("h", hourStart(1).Unix(), flagB, int64(5))
	goodLast := lastDoc(flagB, int64(5_000))
	ordered := func(names ...string) bson.D {
		values := map[string]any{"s": flagSetName, "r": "h", "b": hourStart(1).Unix(), "f": flagA}
		id := make(bson.D, 0, len(names))

		for _, name := range names {
			id = append(id, bson.E{Key: name, Value: values[name]})
		}

		return id
	}
	badKey := func(field string, value any) bson.D {
		id := ordered("s", "r", "b", "f")
		for i := range id {
			if id[i].Key == field {
				id[i].Value = value
			}
		}

		return bson.D{{Key: fieldID, Value: id}, {Key: "n", Value: int64(1)}}
	}

	// the buckets: counts skip each of them
	foreignBuckets := map[string]bson.D{
		"no _id":                  {{Key: "n", Value: int64(1)}},
		"an _id that is a text":   {{Key: fieldID, Value: "x"}, {Key: "n", Value: int64(1)}},
		"no count":                {{Key: fieldID, Value: ordered("s", "r", "b", "f")}},
		"a count that is text":    bucket("h", hourStart(1).Unix(), flagA, "7"),
		"a count that is null":    bucket("h", hourStart(1).Unix(), flagA, nil),
		"a fractional count":      bucket("h", hourStart(1).Unix(), flagA, 1.5),
		"a count that is NaN":     bucket("h", hourStart(1).Unix(), flagA, math.NaN()),
		"an infinite count":       bucket("h", hourStart(1).Unix(), flagA, math.Inf(1)),
		"a count over 2^53":       bucket("h", hourStart(1).Unix(), flagA, float64(1<<53)*2),
		"a negative count":        bucket("h", hourStart(1).Unix(), flagA, int64(-5)),
		"a flag that is a number": badKey("f", int64(3)),
		"a start that is text":    badKey("b", "soon"),
		"an unknown resolution":   bucket("w", hourStart(1).Unix(), flagA, int64(1)),
		"the _id fields in another way": {
			{Key: fieldID, Value: ordered("s", "b", "r", "f")},
			{Key: "n", Value: int64(1)},
		},
		"the _id fields reversed": {
			{Key: fieldID, Value: ordered("f", "b", "r", "s")},
			{Key: "n", Value: int64(1)},
		},
		"an _id with a field too many": {
			{Key: fieldID, Value: append(ordered("s", "r", "b", "f"), bson.E{Key: "x", Value: 1})},
		},
	}

	for name, doc := range foreignBuckets {
		t.Run("counts "+name, func(t *testing.T) {
			t.Parallel()

			got, err := newStore(t, newStub(reply{docs: []any{doc, goodBucket}})).
				Counts(ctx, flagSetName, store.Hour, hourStart(1), hourStart(3), nil)
			require.NoError(t, err)
			require.Len(t, got, 1)
			assert.Equal(t, flagB, got[0].Key)
			assert.Equal(t, int64(5), got[0].Buckets[0].Count)
		})
	}

	// the last uses that a query can return and that the reader still skips: a scan can read their position
	lastID := func(names ...string) bson.D {
		values := map[string]any{"s": flagSetName, "f": flagA}
		id := make(bson.D, 0, len(names))

		for _, name := range names {
			id = append(id, bson.E{Key: name, Value: values[name]})
		}

		return id
	}
	placedLast := map[string]bson.D{
		"a negative at":                 {{Key: fieldID, Value: lastID("s", "f")}, {Key: "at", Value: int64(-1)}},
		"the _id fields in another way": {{Key: fieldID, Value: lastID("f", "s")}, {Key: "at", Value: int64(7)}},
		"an _id with no set":            {{Key: fieldID, Value: lastID("f")}, {Key: "at", Value: int64(7)}},
		"an _id with a field too many": {{Key: fieldID, Value: append(lastID("s", "f"), bson.E{Key: "x", Value: 1})},
			{Key: "at", Value: int64(7)}},
	}
	// the last uses that a scan never gets, because its query asks for a flag name and a use time
	unplacedLast := map[string]bson.D{
		"no at":                   {{Key: fieldID, Value: lastID("s", "f")}},
		"an at that is text":      lastDoc(flagA, "now"),
		"an at that is null":      lastDoc(flagA, nil),
		"an at that is not whole": lastDoc(flagA, 7.5),
		"an at that is NaN":       lastDoc(flagA, math.NaN()),
		"an at above 2^53":        lastDoc(flagA, 9007199254740994.0),
		"an at that is an array":  lastDoc(flagA, bson.A{int64(100)}),
		"an _id with no flag":     {{Key: fieldID, Value: lastID("s")}, {Key: "at", Value: int64(7)}},
		"an _id that is text":     {{Key: fieldID, Value: "x"}, {Key: "at", Value: int64(7)}},
	}

	wantLast := []store.KeyLastUsed{{Key: flagB, At: time.Unix(5_000, 0).UTC(), Seen: true}}

	for name, doc := range placedLast {
		t.Run("last used "+name, func(t *testing.T) {
			t.Parallel()

			got, err := newStore(t, newStub(reply{docs: []any{doc, goodLast}})).LastUsed(ctx, flagSetName, nil)
			require.NoError(t, err)
			assert.Equal(t, wantLast, got)
		})

		t.Run("scan "+name, func(t *testing.T) {
			t.Parallel()

			got, err := newStore(
				t,
				newStub(reply{docs: []any{doc, goodLast}}),
			).Scan(ctx, flagSetName, at(), store.Page{})
			require.NoError(t, err)
			assert.Equal(t, wantLast, got.Keys)
		})
	}

	for name, doc := range unplacedLast {
		t.Run("last used "+name, func(t *testing.T) {
			t.Parallel()

			got, err := newStore(t, newStub(reply{docs: []any{doc, goodLast}})).LastUsed(ctx, flagSetName, nil)
			require.NoError(t, err)
			assert.Equal(t, wantLast, got)
		})
	}
}

// A run of documents that the reader skips costs a few queries and not one for each entry of the page: the rounds
// grow, and the context ends the call between them.
func TestStore_Scan_ForeignRunIsBounded(t *testing.T) {
	t.Parallel()

	const poison = 10_000

	var queries atomic.Int64

	next := 0
	find := func(
		_ context.Context, _ string, _ bson.D, opts *options.FindOptionsBuilder,
	) (*mongo.Cursor, error) {
		queries.Add(1)

		var applied options.FindOptions

		for _, apply := range opts.List() {
			require.NoError(t, apply(&applied))
		}

		docs := []any{}

		for ; len(docs) < int(*applied.Limit) && next < poison; next++ {
			docs = append(docs, lastDoc("bad\xff", int64(next)))
		}

		if next == poison && len(docs) < int(*applied.Limit) {
			docs = append(docs, lastDoc(flagA, int64(poison)))
			next++
		}

		return mongo.NewCursorFromDocuments(docs, nil, nil)
	}

	reader, err := mongostore.New(find, mongostore.WithNow(newClock(at()).Now))
	require.NoError(t, err)

	got, err := reader.Scan(t.Context(), flagSetName, at(), store.Page{Limit: 1})
	require.NoError(t, err)
	require.Len(t, got.Keys, 1)
	assert.Equal(t, flagA, got.Keys[0].Key)
	assert.LessOrEqual(t, queries.Load(), int64(30), "the review's case made 5,001 queries")

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	_, err = reader.Scan(ctx, flagSetName, at(), store.Page{Limit: 1})
	require.ErrorIs(t, err, context.Canceled)
}

// More than 1,000 named keys go in chunks of 1,000, and a later chunk that fails ends the call with the class.
func TestStore_Chunks(t *testing.T) {
	t.Parallel()

	keys := make([]string, 2001)
	for i := range keys {
		keys[i] = fmt.Sprintf("key-%04d", i)
	}

	tests := []struct {
		call func(reader *mongostore.Store) error
		name string
	}{
		{name: "counts", call: func(r *mongostore.Store) error {
			_, err := r.Counts(t.Context(), flagSetName, store.Hour, hourStart(1), hourStart(2), keys)

			return passed(err)
		}},
		{name: "last used", call: func(r *mongostore.Store) error {
			_, err := r.LastUsed(t.Context(), flagSetName, keys)

			return passed(err)
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name+" in chunks", func(t *testing.T) {
			t.Parallel()

			fake := newStub()
			require.NoError(t, tt.call(newStore(t, fake)))
			require.Len(t, fake.calls, 3)

			sizes := make([]int, 0, len(fake.calls))

			for _, c := range fake.calls {
				sizes = append(sizes, inLen(t, c.filter))
			}

			assert.Equal(t, []int{1000, 1000, 1}, sizes)
		})

		t.Run(tt.name+" fails at a later chunk", func(t *testing.T) {
			t.Parallel()

			fake := newStub(reply{}, reply{err: errRefused})
			err := tt.call(newStore(t, fake))
			require.ErrorIs(t, err, store.ErrUnavailable)
			assert.NotContains(t, err.Error(), "secret-host")
			assert.Len(t, fake.calls, 2, "the call stops at the failing chunk")
		})
	}
}

// inLen is the number of flags that the filter names with $in.
func inLen(t *testing.T, filter bson.D) int {
	t.Helper()

	for _, e := range filter {
		if e.Key != "_id.f" {
			continue
		}

		in, ok := e.Value.(bson.D)
		require.True(t, ok)

		list, ok := in[0].Value.([]string)
		require.True(t, ok)

		return len(list)
	}

	return -1
}

func TestStore_Scan(t *testing.T) {
	t.Parallel()

	entry := func(key string, secs int64) store.KeyLastUsed {
		return store.KeyLastUsed{Key: key, At: time.Unix(secs, 0).UTC(), Seen: true}
	}

	tests := []struct {
		name      string
		wantNext  string
		replies   []reply
		page      store.Page
		wantKeys  []store.KeyLastUsed
		wantCalls int
	}{
		{
			name:      "a short page has no next page",
			replies:   []reply{{docs: []any{lastDoc(flagA, int64(10))}}},
			page:      store.Page{Limit: 2},
			wantKeys:  []store.KeyLastUsed{entry(flagA, 10)},
			wantCalls: 1,
		},
		{
			name: "one more than the page gives the cursor of the last entry, ties on the second included",
			replies: []reply{{docs: []any{
				lastDoc(flagA, int64(10)), lastDoc(flagB, int64(10)), lastDoc("c", int64(10)),
			}}},
			page:      store.Page{Limit: 2},
			wantKeys:  []store.KeyLastUsed{entry(flagA, 10), entry(flagB, 10)},
			wantNext:  store.EncodeCursor(flagSetName, 10, flagB),
			wantCalls: 1,
		},
		{
			name: "a poison document is skipped and the query goes on from it",
			replies: []reply{
				{docs: []any{
					lastDoc(flagA, int64(10)), lastDoc("bad\xff", int64(11)),
					lastDoc(flagB, int64(12)),
				}},
				{docs: []any{lastDoc("c", int64(13))}},
			},
			page:      store.Page{Limit: 2},
			wantKeys:  []store.KeyLastUsed{entry(flagA, 10), entry(flagB, 12)},
			wantNext:  store.EncodeCursor(flagSetName, 12, flagB),
			wantCalls: 2,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fake := newStub(tt.replies...)
			got, err := newStore(t, fake).Scan(t.Context(), flagSetName, at(), tt.page)
			require.NoError(t, err)
			assert.Equal(t, tt.wantKeys, got.Keys)
			assert.Equal(t, tt.wantNext, got.Next)
			assert.Len(t, fake.calls, tt.wantCalls)
		})
	}
}

func TestStore_Scan_Refused(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr error
		name    string
		flagSet string
		page    store.Page
	}{
		{name: "a negative limit", flagSet: flagSetName, page: store.Page{Limit: -1}, wantErr: store.ErrInvalidPage},
		{
			name:    "a malformed cursor",
			flagSet: flagSetName,
			page:    store.Page{Cursor: "x"},
			wantErr: store.ErrInvalidPage,
		},
		{
			name: "a cursor of another flag set", flagSet: flagSetName,
			page: store.Page{Cursor: store.EncodeCursor("other", 1, flagA)}, wantErr: store.ErrInvalidPage,
		},
		{
			name: "a cursor that names a poison key", flagSet: flagSetName,
			page: store.Page{Cursor: store.EncodeCursor(flagSetName, 1, "bad\xff")}, wantErr: store.ErrInvalidPage,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fake := newStub()
			_, err := newStore(t, fake).Scan(t.Context(), tt.flagSet, at(), tt.page)
			require.ErrorIs(t, err, tt.wantErr)
			assert.Empty(t, fake.calls)
		})
	}

	got, err := newStore(t, newStub()).Scan(t.Context(), "bad\xffset", at(), store.Page{})
	require.NoError(t, err)
	assert.Equal(t, store.KeyPage{}, got)
}

// A period that is empty or reversed is an error for a direct caller, never a panic.
func TestStore_Counts_InvalidPeriod(t *testing.T) {
	t.Parallel()

	tests := []struct {
		from, until time.Time
		name        string
	}{
		{name: "reversed", from: hourStart(3), until: hourStart(1)},
		{name: "equal", from: hourStart(1), until: hourStart(1)},
		{name: "equal inside a bucket", from: hourStart(1).Add(time.Minute), until: hourStart(1).Add(time.Minute)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fake := newStub()
			_, err := newStore(t, fake).Counts(t.Context(), flagSetName, store.Hour, tt.from, tt.until, nil)
			require.ErrorIs(t, err, store.ErrInvalidPeriod)
			assert.Empty(t, fake.calls)
		})
	}
}

func TestStore_Counts_InvalidGranularity(t *testing.T) {
	t.Parallel()

	fake := newStub()
	_, err := newStore(t, fake).Counts(t.Context(), flagSetName, store.Granularity(7), hourStart(1), hourStart(2), nil)
	require.ErrorIs(t, err, store.ErrInvalidGranularity)
	assert.Empty(t, fake.calls)
}

// The expiry comes from the injected clock: a document is read with the instant of the clock, never of the server.
func TestStore_ExpiryComesFromTheClock(t *testing.T) {
	t.Parallel()

	fake := newStub()
	clock := newClock(at())

	reader, err := mongostore.New(fake.Find, mongostore.WithNow(clock.Now))
	require.NoError(t, err)

	_, err = reader.LastUsed(t.Context(), flagSetName, nil)
	require.NoError(t, err)

	clock.nanos.Add(int64(time.Hour))

	_, err = reader.LastUsed(t.Context(), flagSetName, nil)
	require.NoError(t, err)
	require.Len(t, fake.calls, 2)
	assert.Contains(t, ext(t, fake.calls[0].filter), "2099-06-16T12:00:00Z")
	assert.Contains(t, ext(t, fake.calls[1].filter), "2099-06-16T13:00:00Z")
}

func TestStore_Errors(t *testing.T) {
	t.Parallel()

	hostile := "secret-host:27017 secret-db secret-coll flag-secret"

	tests := []struct {
		err      error
		stream   error
		wantIs   error
		name     string
		wantText string
	}{
		{
			name:     "an answer of the server",
			err:      mongo.CommandError{Code: 13, Message: hostile},
			wantIs:   store.ErrReplied,
			wantText: "13",
		},
		{
			name:   "an answer with no sane code",
			err:    mongo.CommandError{Code: 0, Message: hostile},
			wantIs: store.ErrUnexpectedReply,
		},
		{
			name:   "a server that cannot be selected",
			err:    topology.ServerSelectionError{Wrapped: errRefused},
			wantIs: store.ErrUnavailable,
		},
		{name: "a broken connection", err: errRefused, wantIs: store.ErrUnavailable},
		{name: "a cancelled context", err: fmt.Errorf("x: %w", context.Canceled), wantIs: context.Canceled},
		{
			name:     "a failure of the cursor",
			stream:   mongo.CommandError{Code: 175, Message: hostile},
			wantIs:   store.ErrReplied,
			wantText: "175",
		},
		{name: "a broken cursor", stream: errRefused, wantIs: store.ErrUnavailable},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			reply := reply{err: tt.err, streamErr: tt.stream, docs: []any{lastDoc(flagA, int64(1))}}
			reader := newStore(t, newStub(reply))

			_, errs := reader.LastUsed(t.Context(), flagSetName, nil)
			require.ErrorIs(t, errs, tt.wantIs)

			for _, secret := range []string{"secret-host", "secret-db", "secret-coll", "flag-secret"} {
				assert.NotContains(t, errs.Error(), secret)
			}

			if tt.wantText != "" {
				assert.Contains(t, errs.Error(), tt.wantText)
			}
		})
	}
}

// A find that gives no cursor and no error is an unexpected reply, not a panic.
func TestStore_NoCursor(t *testing.T) {
	t.Parallel()

	var none *mongo.Cursor

	reader, err := mongostore.New(
		func(context.Context, string, bson.D, *options.FindOptionsBuilder) (*mongo.Cursor, error) {
			return none, nil
		},
	)
	require.NoError(t, err)

	_, err = reader.LastUsed(t.Context(), flagSetName, nil)
	require.ErrorIs(t, err, store.ErrUnexpectedReply)
}

// A find that the server holds ends at the read timeout with the deadline, for every method.
func TestStore_ReadTimeout(t *testing.T) {
	t.Parallel()

	tests := map[string]func(ctx context.Context, reader *mongostore.Store) error{
		"a counts read": func(ctx context.Context, reader *mongostore.Store) error {
			_, err := reader.Counts(ctx, flagSetName, store.Hour, hourStart(1), hourStart(2), nil)

			return passed(err)
		},
		"a last used read": func(ctx context.Context, reader *mongostore.Store) error {
			_, err := reader.LastUsed(ctx, flagSetName, nil)

			return passed(err)
		},
		"a scan read": func(ctx context.Context, reader *mongostore.Store) error {
			_, err := reader.Scan(ctx, flagSetName, at(), store.Page{})

			return passed(err)
		},
	}

	for name, read := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			held := func(
				ctx context.Context, _ string, _ bson.D, _ *options.FindOptionsBuilder,
			) (*mongo.Cursor, error) {
				<-ctx.Done()

				return nil, fmt.Errorf("held: %w", ctx.Err())
			}

			reader, err := mongostore.New(held, mongostore.WithReadTimeout(10*time.Millisecond))
			require.NoError(t, err)

			done := make(chan error, 1)

			go func() { done <- read(t.Context(), reader) }()

			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()

			select {
			case err = <-done:
				require.ErrorIs(t, err, context.DeadlineExceeded)
			case <-ctx.Done():
				require.FailNow(t, "the read outlived its timeout")
			}
		})
	}
}

// A flag set over 1,024 bytes is never stored (the exporter leaves it out): every read answers it as absent without a
// query, as the postgresql adapter does.
func TestStore_NameOverTheBoundAsksNothing(t *testing.T) {
	t.Parallel()

	long := strings.Repeat("s", 1025)
	tests := map[string]func(reader *mongostore.Store) error{
		"counts": func(reader *mongostore.Store) error {
			_, err := reader.Counts(t.Context(), long, store.Hour, hourStart(1), hourStart(2), []string{flagA})

			return passed(err)
		},
		"last used": func(reader *mongostore.Store) error {
			_, err := reader.LastUsed(t.Context(), long, []string{flagA})

			return passed(err)
		},
		"scan": func(reader *mongostore.Store) error {
			_, err := reader.Scan(t.Context(), long, at(), store.Page{})

			return passed(err)
		},
	}

	for name, read := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			fake := newStub()
			require.NoError(t, read(newStore(t, fake)))
			assert.Empty(t, fake.calls)
		})
	}
}

// A number that another tool wrote as a double is read when it is whole, finite and within 2^53: the exporter's $inc
// keeps such a field a double, so skipping it would undercount the key for ever.
func TestStore_WholeDoubles(t *testing.T) {
	t.Parallel()

	ctx := t.Context()

	t.Run("counts", func(t *testing.T) {
		t.Parallel()

		got, err := newStore(t, newStub(reply{docs: []any{
			bucket("h", hourStart(1).Unix(), flagA, 6.0),
			bucket("h", hourStart(2).Unix(), flagA, float64(1<<53)),
			bucket("h", hourStart(1).Unix(), flagB, 1.5),
		}})).Counts(ctx, flagSetName, store.Hour, hourStart(1), hourStart(3), []string{flagA, flagB})
		require.NoError(t, err)
		require.Len(t, got, 2)
		assert.Equal(t, []int64{6, 1 << 53}, []int64{got[0].Buckets[0].Count, got[0].Buckets[1].Count})
		assert.Equal(t, int64(0), got[1].Buckets[0].Count, "a double that is not whole is skipped")
	})

	t.Run("last used and scan", func(t *testing.T) {
		t.Parallel()

		want := []store.KeyLastUsed{{Key: flagA, At: time.Unix(5_000, 0).UTC(), Seen: true}}

		last, err := newStore(t, newStub(reply{docs: []any{lastDoc(flagA, 5_000.0)}})).LastUsed(ctx, flagSetName, nil)
		require.NoError(t, err)
		assert.Equal(t, want, last)

		scanned, err := newStore(t, newStub(reply{docs: []any{lastDoc(flagA, 5_000.0)}})).
			Scan(ctx, flagSetName, at(), store.Page{})
		require.NoError(t, err)
		assert.Equal(t, want, scanned.Keys)
	})
}

func TestWithKeyPrefix(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		prefix      string
		wantBuckets string
		wantLast    string
	}{
		{
			name: "the default prefix", prefix: "",
			wantBuckets: mongostore.DefaultKeyPrefix + "_buckets", wantLast: mongostore.DefaultKeyPrefix + "_last",
		},
		{
			name: "the default prefix, named", prefix: mongostore.DefaultKeyPrefix,
			wantBuckets: "semaphore_usage_buckets", wantLast: "semaphore_usage_last",
		},
		{name: "another prefix", prefix: "acme_mongo", wantBuckets: "acme_mongo_buckets", wantLast: "acme_mongo_last"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fake := newStub()

			reader, err := mongostore.New(fake.Find, mongostore.WithKeyPrefix(tt.prefix))
			require.NoError(t, err)

			_, err = reader.Counts(t.Context(), flagSetName, store.Hour, hourStart(1), hourStart(2), []string{flagA})
			require.NoError(t, err)

			_, err = reader.LastUsed(t.Context(), flagSetName, []string{flagA})
			require.NoError(t, err)

			_, err = reader.Scan(t.Context(), flagSetName, at(), store.Page{Limit: 1})
			require.NoError(t, err)

			require.Len(t, fake.calls, 3)
			assert.Equal(t, tt.wantBuckets, fake.calls[0].collection, "counts read the buckets collection")
			assert.Equal(t, tt.wantLast, fake.calls[1].collection, "last used reads the last collection")
			assert.Equal(t, tt.wantLast, fake.calls[2].collection, "a scan reads the last collection")
		})
	}
}
