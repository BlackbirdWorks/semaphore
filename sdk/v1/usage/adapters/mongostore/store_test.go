package mongostore_test

import (
	"context"
	"fmt"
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

			reader, err := mongostore.New(tt.find, tt.prefix)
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

	_, err := mongostore.New(mongostore.DatabaseFind(nil), "")
	require.ErrorIs(t, err, mongostore.ErrNilClient)
	assert.Equal(t, "semaphore_usage", mongostore.DefaultKeyPrefix)
}

func TestWithNow(t *testing.T) {
	t.Parallel()

	fake := newStub()
	reader, err := mongostore.New(fake.Find, "", mongostore.WithNow(nil))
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
				bucket("h", start(1), flagA, 3.0),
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
			name: "the whole set is sorted, a foreign number type is read, a poison key is left out",
			docs: []any{
				lastDoc(flagB, int32(5_000)), lastDoc(flagA, 5000.0),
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

// Documents of the wrong shape are an unexpected reply, never a panic and never a zero.
func TestStore_BadDocuments(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	noID := bson.D{{Key: "n", Value: int64(1)}}
	badKey := func(field string, value any) bson.D {
		id := bson.D{
			{Key: "s", Value: flagSetName},
			{Key: "r", Value: "h"},
			{Key: "b", Value: hourStart(1).Unix()},
			{Key: "f", Value: flagA},
		}
		for i := range id {
			if id[i].Key == field {
				id[i].Value = value
			}
		}

		return bson.D{{Key: fieldID, Value: id}, {Key: "n", Value: int64(1)}}
	}

	badBuckets := map[string]bson.D{
		"no _id":                  noID,
		"an _id that is a text":   {{Key: fieldID, Value: "x"}, {Key: "n", Value: int64(1)}},
		"no count":                {{Key: fieldID, Value: badKey("f", flagA)[0].Value}},
		"a count that is text":    bucket("h", hourStart(1).Unix(), flagA, "7"),
		"a fractional count":      bucket("h", hourStart(1).Unix(), flagA, 1.5),
		"a flag that is a number": badKey("f", int64(3)),
		"a start that is text":    badKey("b", "soon"),
	}

	for name, doc := range badBuckets {
		t.Run("counts "+name, func(t *testing.T) {
			t.Parallel()

			_, err := newStore(
				t,
				newStub(reply{docs: []any{doc}}),
			).Counts(ctx, flagSetName, store.Hour, hourStart(1), hourStart(3), nil)
			require.ErrorIs(t, err, store.ErrUnexpectedReply)
		})
	}

	badLast := map[string]bson.D{
		"no at": {
			{Key: fieldID, Value: bson.D{{Key: "s", Value: flagSetName}, {Key: "f", Value: flagA}}},
		},
		"an at that is text": lastDoc(flagA, "now"),
		"an _id with no flag": {
			{Key: fieldID, Value: bson.D{{Key: "s", Value: flagSetName}}},
			{Key: "at", Value: int64(1)},
		},
	}

	for name, doc := range badLast {
		t.Run("last used "+name, func(t *testing.T) {
			t.Parallel()

			_, err := newStore(t, newStub(reply{docs: []any{doc}})).LastUsed(ctx, flagSetName, nil)
			require.ErrorIs(t, err, store.ErrUnexpectedReply)
		})

		t.Run("scan "+name, func(t *testing.T) {
			t.Parallel()

			_, err := newStore(t, newStub(reply{docs: []any{doc}})).Scan(ctx, flagSetName, at(), store.Page{})
			require.ErrorIs(t, err, store.ErrUnexpectedReply)
		})
	}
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

	reader, err := mongostore.New(fake.Find, "", mongostore.WithNow(clock.Now))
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
		"",
	)
	require.NoError(t, err)

	_, err = reader.LastUsed(t.Context(), flagSetName, nil)
	require.ErrorIs(t, err, store.ErrUnexpectedReply)
}
