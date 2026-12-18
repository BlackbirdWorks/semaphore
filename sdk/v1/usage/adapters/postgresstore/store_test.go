package postgresstore_test

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/postgresstore"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
	"github.com/blackbirdworks/semaphore/testhelpers/fixture"
)

// The query methods of the drivers' own types are query functions: the adapter takes a pool, a connection or a
// transaction.
var (
	_ postgresstore.QueryFunc = new(pgxpool.Pool).Query
	_ postgresstore.QueryFunc = new(pgx.Conn).Query
)

// txQuery is the query function of a transaction.
func txQuery(tx pgx.Tx) postgresstore.QueryFunc { return tx.Query }

const (
	flagSetName = "default"
	flagA       = "a"
	flagB       = "b"
)

func hourStart(h int) time.Time {
	return at().Truncate(24 * time.Hour).Add(time.Duration(h) * time.Hour)
}

func TestNew_TxQuery(t *testing.T) {
	t.Parallel()

	assert.NotNil(t, txQuery)
}

func TestNew(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr error
		query   postgresstore.QueryFunc
		name    string
		prefix  string
	}{
		{name: "the default prefix", query: newStub().Query},
		{name: "a prefix with a quote", query: newStub().Query, prefix: `we"ird`},
		{name: "a nil querier", wantErr: postgresstore.ErrNilClient},
		{
			name:    "a prefix too long",
			query:   newStub().Query,
			prefix:  strings.Repeat("p", 56),
			wantErr: postgresstore.ErrInvalidTablePrefix,
		},
		{name: "the longest prefix", query: newStub().Query, prefix: strings.Repeat("p", 55)},
		{
			name: "a prefix with NUL", query: newStub().Query, prefix: "a\x00b",
			wantErr: postgresstore.ErrInvalidTablePrefix,
		},
		{
			name:    "a prefix that is no UTF-8",
			query:   newStub().Query,
			prefix:  "a\xffb",
			wantErr: postgresstore.ErrInvalidTablePrefix,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := postgresstore.New(tt.query, postgresstore.WithTablePrefix(tt.prefix))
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

func TestNew_NilClock(t *testing.T) {
	t.Parallel()

	fake := newStub()
	reader, err := postgresstore.New(fake.Query, postgresstore.WithNow(nil))
	require.NoError(t, err)

	_, err = reader.LastUsed(t.Context(), flagSetName, nil)
	require.NoError(t, err)
	require.Len(t, fake.calls, 1)
	assert.False(t, timeArg(t, fake.calls[0], 1).IsZero(), "a nil clock leaves the default: the statement has a time")
}

func TestStore_Counts(t *testing.T) {
	t.Parallel()

	manyKeys := make([]string, 1001)
	for i := range manyKeys {
		manyKeys[i] = fmt.Sprintf("key-%04d", i)
	}

	row := func(flag string, h int, n int64) []any { return []any{flag, hourStart(h), n} }

	tests := []struct {
		from, to   time.Time
		name       string
		wantFile   string
		keys       []string
		replies    []reply
		wantSeries []store.KeySeries
		res        store.Granularity
		wantCalls  int
	}{
		{
			name:      "named keys, zero filled in the order of the keys",
			wantFile:  "counts_named.txt",
			keys:      []string{flagB, flagA},
			from:      hourStart(1),
			to:        hourStart(4),
			res:       store.Hour,
			wantCalls: 1,
			replies:   []reply{{rows: [][]any{row(flagA, 2, 5), row(flagA, 3, 1)}}},
			wantSeries: []store.KeySeries{
				{Key: flagB, Buckets: zeros(1, 3)},
				{Key: flagA, Buckets: []store.Bucket{
					{Start: hourStart(1)}, {Start: hourStart(2), Count: 5}, {Start: hourStart(3), Count: 1},
				}},
			},
		},
		{
			name: "a whole set holds the keys found, sorted", wantFile: "counts_whole.txt",
			from: hourStart(1).Add(30 * time.Minute), to: hourStart(2).Add(time.Minute), res: store.Hour, wantCalls: 1,
			replies: []reply{{rows: [][]any{row(flagB, 1, 2), row(flagA, 1, 7), row(flagB, 2, 4)}}},
			wantSeries: []store.KeySeries{
				{Key: flagA, Buckets: []store.Bucket{{Start: hourStart(1), Count: 7}, {Start: hourStart(2)}}},
				{Key: flagB, Buckets: []store.Bucket{{Start: hourStart(1), Count: 2}, {Start: hourStart(2), Count: 4}}},
			},
		},
		{
			name: "daily buckets", wantFile: "counts_day.txt", keys: []string{flagA},
			from: hourStart(0), to: hourStart(48), res: store.Day, wantCalls: 1,
			replies: []reply{{rows: [][]any{{flagA, hourStart(24), int64(3)}}}},
			wantSeries: []store.KeySeries{{Key: flagA, Buckets: []store.Bucket{
				{Start: hourStart(0)}, {Start: hourStart(24), Count: 3},
			}}},
		},
		{
			name: "more than 1,000 keys are two statements", wantFile: "counts_chunks.txt", keys: manyKeys,
			from: hourStart(1), to: hourStart(2), res: store.Hour, wantCalls: 2,
			replies: []reply{
				{rows: [][]any{row(manyKeys[0], 1, 1)}}, {rows: [][]any{row(manyKeys[1000], 1, 9)}},
			},
		},
		{
			name: "rows that are no bucket of the range are left out", keys: []string{flagA},
			from: hourStart(1), to: hourStart(3), res: store.Hour, wantCalls: 1,
			replies: []reply{{rows: [][]any{
				row(flagA, 0, 1), row(flagA, 3, 1), {flagA, hourStart(1).Add(time.Minute), int64(1)}, row(flagA, 2, 4),
			}}},
			wantSeries: []store.KeySeries{{Key: flagA, Buckets: []store.Bucket{
				{Start: hourStart(1)}, {Start: hourStart(2), Count: 4},
			}}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fake := newStub(tt.replies...)
			reader := newStore(t, fake, newClock(at()))

			got, err := reader.Counts(t.Context(), flagSetName, tt.res, tt.from, tt.to, tt.keys)
			require.NoError(t, err)
			assert.Len(t, fake.calls, tt.wantCalls)
			assert.Len(t, fake.calls, int(fake.closed.Load()), "every result is closed")

			if tt.wantFile != "" {
				fixture.Assert(t, fixturesFS, tt.wantFile, render(fake.calls))
			}

			if tt.wantSeries != nil {
				assert.Equal(t, tt.wantSeries, got)
			}

			if tt.wantCalls == 2 {
				require.Len(t, got, 1001)
				assert.Equal(t, int64(1), got[0].Buckets[0].Count)
				assert.Equal(t, int64(9), got[1000].Buckets[0].Count)
			}
		})
	}
}

func zeros(first, n int) []store.Bucket {
	out := make([]store.Bucket, n)
	for i := range out {
		out[i].Start = hourStart(first + i)
	}

	return out
}

func TestStore_Counts_Absent(t *testing.T) {
	t.Parallel()

	poison := []string{"a\x00b", "\xff\xfe", strings.Repeat("k", 1025)}
	tests := []struct {
		name      string
		flagSet   string
		keys      []string
		wantKeys  []string
		wantArgs  [][]string
		wantCalls int
	}{
		{name: "keys that PostgreSQL cannot hold are zero and never sent", flagSet: flagSetName,
			keys: append([]string{flagA}, poison...), wantKeys: append([]string{flagA}, poison...), wantCalls: 1,
			wantArgs: [][]string{{flagA}}},
		{name: "only poison keys ask nothing", flagSet: flagSetName, keys: poison, wantKeys: poison},
		{name: "a poison flag set asks nothing", flagSet: "s\x00", keys: []string{flagA}, wantKeys: []string{flagA}},
		{name: "a poison flag set with no keys is empty", flagSet: "s\xff"},
		{name: "a flag set over 1024 bytes asks nothing", flagSet: strings.Repeat("s", 1025),
			keys: []string{flagA}, wantKeys: []string{flagA}},
		{
			name:    "a key of exactly 1024 bytes is sent",
			flagSet: flagSetName,
			keys:    []string{strings.Repeat("k", 1024)},
			wantKeys: []string{
				strings.Repeat("k", 1024),
			},
			wantCalls: 1,
			wantArgs:  [][]string{{strings.Repeat("k", 1024)}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fake := newStub()
			reader := newStore(t, fake, newClock(at()))

			got, err := reader.Counts(t.Context(), tt.flagSet, store.Hour, hourStart(1), hourStart(2), tt.keys)
			require.NoError(t, err)
			require.NotNil(t, got)
			assert.Len(t, fake.calls, tt.wantCalls)

			keys := make([]string, 0, len(got))

			for _, series := range got {
				keys = append(keys, series.Key)

				assert.Equal(t, []store.Bucket{{Start: hourStart(1)}}, series.Buckets)
			}

			assert.ElementsMatch(t, tt.wantKeys, keys)

			sent := make([][]string, 0, len(fake.calls))

			for _, c := range fake.calls {
				sent = append(sent, keysArg(t, c, len(c.args)-1))

				assert.NotContains(t, render(fake.calls), "\x00")
			}

			assert.ElementsMatch(t, tt.wantArgs, sent)
		})
	}
}

func TestStore_Counts_InvalidPeriod(t *testing.T) {
	t.Parallel()

	for name, until := range map[string]time.Time{"reversed": hourStart(1), "equal": hourStart(4)} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			fake := newStub()
			reader := newStore(t, fake, newClock(at()))

			_, err := reader.Counts(t.Context(), flagSetName, store.Hour, hourStart(4), until, nil)
			require.ErrorIs(t, err, store.ErrInvalidPeriod)
			assert.Empty(t, fake.calls)
		})
	}
}

func TestStore_Counts_InvalidGranularity(t *testing.T) {
	t.Parallel()

	fake := newStub()
	reader := newStore(t, fake, newClock(at()))

	_, err := reader.Counts(t.Context(), flagSetName, store.Granularity(9), hourStart(1), hourStart(2), nil)
	require.ErrorIs(t, err, store.ErrInvalidGranularity)
	assert.Empty(t, fake.calls)
}

func TestStore_LastUsed(t *testing.T) {
	t.Parallel()

	used := func(secs int64) time.Time { return time.Unix(secs, 0).UTC() }

	tests := []struct {
		name      string
		wantFile  string
		flagSet   string
		keys      []string
		replies   []reply
		want      []store.KeyLastUsed
		wantCalls int
	}{
		{
			name:      "named keys in the order of the keys, unknown ones unseen",
			wantFile:  "last_named.txt",
			flagSet:   flagSetName,
			keys:      []string{flagB, "ghost", flagA, "p\x00"},
			wantCalls: 1,
			replies:   []reply{{rows: [][]any{{flagA, int64(100)}, {flagB, int64(200)}}}},
			want: []store.KeyLastUsed{
				{Key: flagB, At: used(200), Seen: true}, {Key: "ghost"}, {Key: flagA, At: used(100), Seen: true},
				{Key: "p\x00"},
			},
		},
		{
			name: "a whole set is sorted by key", wantFile: "last_whole.txt", flagSet: flagSetName, wantCalls: 1,
			replies: []reply{{rows: [][]any{{flagB, int64(200)}, {flagA, int64(100)}}}},
			want: []store.KeyLastUsed{
				{Key: flagA, At: used(100), Seen: true}, {Key: flagB, At: used(200), Seen: true},
			},
		},
		{name: "a poison flag set is empty and asks nothing", flagSet: "x\x00", want: []store.KeyLastUsed{}},
		{
			name: "a key over 1024 bytes is unseen and asks nothing", flagSet: flagSetName,
			keys: []string{strings.Repeat("k", 3000)}, want: []store.KeyLastUsed{{Key: strings.Repeat("k", 3000)}},
		},
		{
			name: "a poison flag set with keys has no use", flagSet: "x\xff", keys: []string{flagA},
			want: []store.KeyLastUsed{{Key: flagA}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fake := newStub(tt.replies...)
			reader := newStore(t, fake, newClock(at()))

			got, err := reader.LastUsed(t.Context(), tt.flagSet, tt.keys)
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
			assert.Len(t, fake.calls, tt.wantCalls)

			if tt.wantFile != "" {
				fixture.Assert(t, fixturesFS, tt.wantFile, render(fake.calls))
			}
		})
	}
}

func TestStore_LastUsed_ManyKeys(t *testing.T) {
	t.Parallel()

	keys := make([]string, 2001)
	for i := range keys {
		keys[i] = fmt.Sprintf("k%d", i)
	}

	fake := newStub()
	reader := newStore(t, fake, newClock(at()))

	got, err := reader.LastUsed(t.Context(), flagSetName, keys)
	require.NoError(t, err)
	assert.Len(t, got, 2001)
	require.Len(t, fake.calls, 3)

	sizes := make([]int, 0, 3)
	for _, c := range fake.calls {
		sizes = append(sizes, len(keysArg(t, c, 2)))
	}

	assert.Equal(t, []int{1000, 1000, 1}, sizes)
}

// The clock is an argument of every statement: a row that expired is left out by the server, as the clock says.
func TestStore_ExpiryComesFromTheClock(t *testing.T) {
	t.Parallel()

	fake := newStub()
	clock := newClock(at())
	reader := newStore(t, fake, clock)
	ctx := t.Context()

	_, err := reader.Counts(ctx, flagSetName, store.Hour, hourStart(1), hourStart(2), []string{flagA})
	require.NoError(t, err)
	_, err = reader.LastUsed(ctx, flagSetName, nil)
	require.NoError(t, err)
	_, err = reader.Scan(ctx, flagSetName, at(), store.Page{})
	require.NoError(t, err)

	clock.Advance(3 * time.Hour)

	_, err = reader.Counts(ctx, flagSetName, store.Hour, hourStart(1), hourStart(2), []string{flagA})
	require.NoError(t, err)
	_, err = reader.LastUsed(ctx, flagSetName, nil)
	require.NoError(t, err)
	_, err = reader.Scan(ctx, flagSetName, at(), store.Page{})
	require.NoError(t, err)

	require.Len(t, fake.calls, 6)

	for i, got := range fake.calls {
		want := at()
		if i >= 3 {
			want = at().Add(3 * time.Hour)
		}

		index := 1
		if i%3 == 0 {
			index = 4
		}

		assert.Equal(t, want, got.args[index], "statement %d", i)
		assert.NotContains(t, strings.ToLower(got.sql), "now()")
	}

	assert.Contains(t, fake.calls[1].sql, "expires_at IS NULL OR expires_at > $2", "no expiry never expires")
	assert.Contains(t, fake.calls[0].sql, "expires_at > $5")
}

func TestStore_Scan(t *testing.T) {
	t.Parallel()

	rows := func(flags ...string) [][]any {
		out := make([][]any, len(flags))
		for i, flag := range flags {
			out[i] = []any{flag, int64(1000 + i)}
		}

		return out
	}

	fake := newStub(reply{rows: rows("a", "b", "c")}, reply{rows: rows("c")})
	reader := newStore(t, fake, newClock(at()))

	first, err := reader.Scan(t.Context(), flagSetName, at(), store.Page{Limit: 2})
	require.NoError(t, err)
	require.Len(t, first.Keys, 2)
	assert.Equal(t, store.KeyLastUsed{Key: "b", At: time.Unix(1001, 0).UTC(), Seen: true}, first.Keys[1])
	require.NotEmpty(t, first.Next)

	cursorAt, cursorKey, err := store.ParseCursor(flagSetName, first.Next)
	require.NoError(t, err)
	assert.Equal(t, int64(1001), cursorAt)
	assert.Equal(t, "b", cursorKey)

	second, err := reader.Scan(t.Context(), flagSetName, at(), store.Page{Limit: 2, Cursor: first.Next})
	require.NoError(t, err)
	assert.Len(t, second.Keys, 1)
	assert.Empty(t, second.Next, "the last page has no cursor")

	fixture.Assert(t, fixturesFS, "scan_pages.txt", render(fake.calls))
	assert.Len(t, fake.calls, int(fake.closed.Load()))
}

func TestStore_Scan_Limits(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		page      store.Page
		wantLimit int64
	}{
		{name: "the default", page: store.Page{}, wantLimit: store.DefaultPageLimit + 1},
		{name: "clamped to the maximum", page: store.Page{Limit: 5000}, wantLimit: store.MaxPageLimit + 1},
		{name: "one", page: store.Page{Limit: 1}, wantLimit: 2},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fake := newStub()
			reader := newStore(t, fake, newClock(at()))

			_, err := reader.Scan(t.Context(), flagSetName, at(), tt.page)
			require.NoError(t, err)
			require.Len(t, fake.calls, 1)
			assert.Equal(t, tt.wantLimit, fake.calls[0].args[5])
			assert.Equal(t, at().Unix(), fake.calls[0].args[2], "before in whole seconds")
			assert.Equal(t, int64(-1), fake.calls[0].args[3], "the first page starts before every entry")
			assert.Empty(t, fake.calls[0].args[4])
		})
	}
}

func TestStore_Scan_Refused(t *testing.T) {
	t.Parallel()

	other := store.EncodeCursor("another", 5, "k")
	poison := store.EncodeCursor(flagSetName, 5, "k\x00")

	tests := []struct {
		name string
		page store.Page
	}{
		{name: "a negative limit", page: store.Page{Limit: -1}},
		{name: "a cursor that is no cursor", page: store.Page{Cursor: "!!"}},
		{name: "a cursor of another flag set", page: store.Page{Cursor: other}},
		{name: "a cursor whose key PostgreSQL cannot hold", page: store.Page{Cursor: poison}},
		{name: "a cursor that is too long", page: store.Page{Cursor: strings.Repeat("A", store.MaxCursorLen+1)}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fake := newStub()
			reader := newStore(t, fake, newClock(at()))

			_, err := reader.Scan(t.Context(), flagSetName, at(), tt.page)
			require.ErrorIs(t, err, store.ErrInvalidPage)
			assert.Empty(t, fake.calls, "a refused page asks nothing")
		})
	}
}

func TestStore_Scan_PoisonFlagSet(t *testing.T) {
	t.Parallel()

	fake := newStub()
	reader := newStore(t, fake, newClock(at()))

	page, err := reader.Scan(t.Context(), "s\x00", at(), store.Page{})
	require.NoError(t, err)
	assert.Equal(t, store.KeyPage{}, page)
	assert.Empty(t, fake.calls)
}

func TestStore_Errors(t *testing.T) {
	t.Parallel()

	pgErr := func(code string) error {
		return fmt.Errorf("wrapped: %w", &pgconn.PgError{Code: code, Message: `relation "secret_table" does not exist`})
	}

	tests := []struct {
		wantClass    error
		name         string
		wantContains string
		reply        reply
	}{
		{
			name: "a refused connection", reply: reply{err: errRefused}, wantClass: store.ErrUnavailable,
		},
		{
			name:         "a reply of the server",
			reply:        reply{err: pgErr("42501")},
			wantClass:    store.ErrReplied,
			wantContains: "42501",
		},
		{
			name:         "a missing table",
			reply:        reply{err: pgErr("42P01")},
			wantClass:    store.ErrReplied,
			wantContains: "42P01",
		},
		{name: "a reply with no valid code", reply: reply{err: pgErr("bad")}, wantClass: store.ErrUnexpectedReply},
		{
			name:      "a cancelled call",
			reply:     reply{err: fmt.Errorf("x: %w", context.Canceled)},
			wantClass: context.Canceled,
		},
		{
			name:      "a call past its deadline",
			reply:     reply{err: context.DeadlineExceeded},
			wantClass: context.DeadlineExceeded,
		},
		{name: "a stream that breaks", reply: reply{streamErr: errBroken}, wantClass: store.ErrUnavailable},
		{
			name:         "a reply in the stream",
			reply:        reply{streamErr: pgErr("57014")},
			wantClass:    store.ErrReplied,
			wantContains: "57014",
		},
		{name: "a row that does not scan", reply: reply{rows: [][]any{{1, 2}}}, wantClass: store.ErrUnexpectedReply},
	}

	calls := map[string]func(*postgresstore.Store) error{
		"counts": func(reader *postgresstore.Store) error {
			_, err := reader.Counts(t.Context(), flagSetName, store.Hour, hourStart(1), hourStart(2), nil)

			return failed(err)
		},
		"last used": func(reader *postgresstore.Store) error {
			_, err := reader.LastUsed(t.Context(), flagSetName, nil)

			return failed(err)
		},
		"scan": func(reader *postgresstore.Store) error {
			_, err := reader.Scan(t.Context(), flagSetName, at(), store.Page{})

			return failed(err)
		},
	}

	for _, tt := range tests {
		for name, run := range calls {
			t.Run(tt.name+" in "+name, func(t *testing.T) {
				t.Parallel()

				fake := newStub(tt.reply)
				err := run(newStore(t, fake, newClock(at())))
				require.ErrorIs(t, err, tt.wantClass)

				for _, secret := range []string{"secret", "semaphore_usage", "SELECT", "5432"} {
					assert.NotContains(t, err.Error(), secret)
				}

				if tt.wantContains != "" {
					assert.Contains(t, err.Error(), tt.wantContains)
				}

				assert.Equal(t, int(fake.closed.Load()), len(fake.calls)-boolToInt(tt.reply.err != nil))
			})
		}
	}
}

func boolToInt(b bool) int {
	if b {
		return 1
	}

	return 0
}

// failed passes the error of a call under test on, wrapped, so that a table of calls can return it.
func failed(err error) error {
	if err != nil {
		return fmt.Errorf("call: %w", err)
	}

	return nil
}

// A read that the server holds (a table lock) ends at the read timeout with the deadline, for every method.
func TestStore_ReadTimeout(t *testing.T) {
	t.Parallel()

	tests := map[string]func(ctx context.Context, reader *postgresstore.Store) error{
		"a counts read": func(ctx context.Context, reader *postgresstore.Store) error {
			_, err := reader.Counts(ctx, flagSetName, store.Hour, hourStart(1), hourStart(2), nil)
			if err != nil {
				return fmt.Errorf("counts: %w", err)
			}

			return nil
		},
		"a last used read": func(ctx context.Context, reader *postgresstore.Store) error {
			_, err := reader.LastUsed(ctx, flagSetName, nil)
			if err != nil {
				return fmt.Errorf("last used: %w", err)
			}

			return nil
		},
		"a scan read": func(ctx context.Context, reader *postgresstore.Store) error {
			_, err := reader.Scan(ctx, flagSetName, at(), store.Page{})
			if err != nil {
				return fmt.Errorf("scan: %w", err)
			}

			return nil
		},
	}

	for name, read := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			held := func(ctx context.Context, _ string, _ ...any) (pgx.Rows, error) {
				<-ctx.Done()

				return nil, fmt.Errorf("held: %w", ctx.Err())
			}

			reader, err := postgresstore.New(held, postgresstore.WithReadTimeout(10*time.Millisecond))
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

func TestWithTablePrefix(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		prefix      string
		wantBuckets string
		wantLast    string
	}{
		{
			name: "the default prefix", prefix: "",
			wantBuckets: `"` + postgresstore.DefaultTablePrefix + `_buckets"`,
			wantLast:    `"` + postgresstore.DefaultTablePrefix + `_last"`,
		},
		{name: "the default prefix, named", prefix: postgresstore.DefaultTablePrefix,
			wantBuckets: `"semaphore_usage_buckets"`, wantLast: `"semaphore_usage_last"`},
		{name: "another prefix", prefix: "acme_pg", wantBuckets: `"acme_pg_buckets"`, wantLast: `"acme_pg_last"`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fake := newStub()

			reader, err := postgresstore.New(fake.Query, postgresstore.WithTablePrefix(tt.prefix))
			require.NoError(t, err)

			_, err = reader.Counts(t.Context(), flagSetName, store.Hour, hourStart(1), hourStart(2), []string{flagA})
			require.NoError(t, err)

			_, err = reader.LastUsed(t.Context(), flagSetName, nil)
			require.NoError(t, err)

			_, err = reader.Scan(t.Context(), flagSetName, at(), store.Page{Limit: 1})
			require.NoError(t, err)

			require.Len(t, fake.calls, 3)
			assert.Contains(t, fake.calls[0].sql, " FROM "+tt.wantBuckets+" ", "counts read the buckets table")
			assert.Contains(t, fake.calls[1].sql, " FROM "+tt.wantLast+" ", "last used reads the last table")
			assert.Contains(t, fake.calls[2].sql, " FROM "+tt.wantLast+" ", "a scan reads the last table")
		})
	}
}
