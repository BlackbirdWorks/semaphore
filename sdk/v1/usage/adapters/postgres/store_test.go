package postgres_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/postgres"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
	"github.com/blackbirdworks/semaphore/testhelpers/fixture"
)

// The drivers' own types are queriers: the adapter takes a pool, a connection or a transaction.
var (
	_ postgres.Querier = (*pgxpool.Pool)(nil)
	_ postgres.Querier = (*pgx.Conn)(nil)
	_ postgres.Querier = pgx.Tx(nil)
)

const (
	flagSetName = "default"
	flagA       = "a"
	flagB       = "b"
)

func hourStart(h int) time.Time {
	return at().Truncate(24 * time.Hour).Add(time.Duration(h) * time.Hour)
}

func TestNew(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr error
		querier postgres.Querier
		name    string
		prefix  string
	}{
		{name: "the default prefix", querier: &stub{}},
		{name: "a prefix with a quote", querier: &stub{}, prefix: `we"ird`},
		{name: "a nil querier", wantErr: postgres.ErrNilClient},
		{name: "a prefix too long", querier: &stub{}, prefix: strings.Repeat("p", 56), wantErr: postgres.ErrInvalidTablePrefix},
		{name: "the longest prefix", querier: &stub{}, prefix: strings.Repeat("p", 55)},
		{name: "a prefix with NUL", querier: &stub{}, prefix: "a\x00b", wantErr: postgres.ErrInvalidTablePrefix},
		{name: "a prefix that is no UTF-8", querier: &stub{}, prefix: "a\xffb", wantErr: postgres.ErrInvalidTablePrefix},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := postgres.New(tt.querier, tt.prefix)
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

	s := &stub{}
	reader, err := postgres.New(s, "", postgres.WithNow(nil))
	require.NoError(t, err)

	_, err = reader.LastUsed(t.Context(), flagSetName, nil)
	require.NoError(t, err)
	require.Len(t, s.calls, 1)
	assert.WithinDuration(t, time.Now(), s.calls[0].args[1].(time.Time), time.Minute, "the default clock is the wall clock")
}

func TestStore_Counts(t *testing.T) {
	t.Parallel()

	manyKeys := make([]string, 1001)
	for i := range manyKeys {
		manyKeys[i] = fmt.Sprintf("key-%04d", i)
	}

	row := func(flag string, h int, n int64) []any { return []any{flag, hourStart(h), n} }

	tests := []struct {
		name       string
		wantFile   string
		keys       []string
		replies    []reply
		from, to   time.Time
		res        store.Granularity
		wantSeries []store.KeySeries
		wantCalls  int
	}{
		{
			name: "named keys, zero filled in the order of the keys", wantFile: "counts_named.txt", keys: []string{flagB, flagA},
			from: hourStart(1), to: hourStart(4), res: store.Hour, wantCalls: 1,
			replies: []reply{{rows: [][]any{row(flagA, 2, 5), row(flagA, 3, 1)}}},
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
		{
			name: "an empty range asks nothing", keys: []string{flagA}, from: hourStart(2), to: hourStart(2),
			res: store.Hour, wantSeries: []store.KeySeries{{Key: flagA, Buckets: []store.Bucket{}}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			s := &stub{replies: tt.replies}
			reader := newStore(t, s, newClock(at()))

			got, err := reader.Counts(t.Context(), flagSetName, tt.res, tt.from, tt.to, tt.keys)
			require.NoError(t, err)
			assert.Len(t, s.calls, tt.wantCalls)
			assert.Equal(t, int(s.closed.Load()), len(s.calls), "every result is closed")

			if tt.wantFile != "" {
				fixture.Assert(t, fixturesFS, tt.wantFile, render(s.calls))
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

	poison := []string{"a\x00b", "\xff\xfe"}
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
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			s := &stub{}
			reader := newStore(t, s, newClock(at()))

			got, err := reader.Counts(t.Context(), tt.flagSet, store.Hour, hourStart(1), hourStart(2), tt.keys)
			require.NoError(t, err)
			require.NotNil(t, got)
			assert.Len(t, s.calls, tt.wantCalls)

			keys := make([]string, 0, len(got))

			for _, series := range got {
				keys = append(keys, series.Key)

				assert.Equal(t, []store.Bucket{{Start: hourStart(1)}}, series.Buckets)
			}

			assert.ElementsMatch(t, tt.wantKeys, keys)

			var sent [][]string

			for _, c := range s.calls {
				sent = append(sent, c.args[len(c.args)-1].([]string))
				assert.NotContains(t, render(s.calls), "\x00")
			}

			assert.Equal(t, tt.wantArgs, sent)
		})
	}
}

func TestStore_Counts_InvalidGranularity(t *testing.T) {
	t.Parallel()

	s := &stub{}
	reader := newStore(t, s, newClock(at()))

	_, err := reader.Counts(t.Context(), flagSetName, store.Granularity(9), hourStart(1), hourStart(2), nil)
	require.ErrorIs(t, err, store.ErrInvalidGranularity)
	assert.Empty(t, s.calls)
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
			name: "named keys in the order of the keys, unknown ones unseen", wantFile: "last_named.txt", flagSet: flagSetName,
			keys: []string{flagB, "ghost", flagA, "p\x00"}, wantCalls: 1,
			replies: []reply{{rows: [][]any{{flagA, int64(100)}, {flagB, int64(200)}}}},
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
			name: "a poison flag set with keys has no use", flagSet: "x\xff", keys: []string{flagA},
			want: []store.KeyLastUsed{{Key: flagA}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			s := &stub{replies: tt.replies}
			reader := newStore(t, s, newClock(at()))

			got, err := reader.LastUsed(t.Context(), tt.flagSet, tt.keys)
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
			assert.Len(t, s.calls, tt.wantCalls)

			if tt.wantFile != "" {
				fixture.Assert(t, fixturesFS, tt.wantFile, render(s.calls))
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

	s := &stub{}
	reader := newStore(t, s, newClock(at()))

	got, err := reader.LastUsed(t.Context(), flagSetName, keys)
	require.NoError(t, err)
	assert.Len(t, got, 2001)
	require.Len(t, s.calls, 3)

	sizes := make([]int, 0, 3)
	for _, c := range s.calls {
		sizes = append(sizes, len(c.args[2].([]string)))
	}

	assert.Equal(t, []int{1000, 1000, 1}, sizes)
}

// The clock is an argument of every statement: a row that expired is left out by the server, as the clock says.
func TestStore_ExpiryComesFromTheClock(t *testing.T) {
	t.Parallel()

	s := &stub{}
	clock := newClock(at())
	reader := newStore(t, s, clock)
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

	require.Len(t, s.calls, 6)

	for i, c := range s.calls {
		want := at()
		if i >= 3 {
			want = at().Add(3 * time.Hour)
		}

		index := 1
		if i%3 == 0 {
			index = 4
		}

		assert.Equal(t, want, c.args[index], "statement %d", i)
		assert.NotContains(t, strings.ToLower(c.sql), "now()")
	}

	assert.Contains(t, s.calls[1].sql, "expires_at IS NULL OR expires_at > $2", "no expiry never expires")
	assert.Contains(t, s.calls[0].sql, "expires_at > $5")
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

	s := &stub{replies: []reply{{rows: rows("a", "b", "c")}, {rows: rows("c")}}}
	reader := newStore(t, s, newClock(at()))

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

	fixture.Assert(t, fixturesFS, "scan_pages.txt", render(s.calls))
	assert.Equal(t, int(s.closed.Load()), len(s.calls))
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

			s := &stub{}
			reader := newStore(t, s, newClock(at()))

			_, err := reader.Scan(t.Context(), flagSetName, at(), tt.page)
			require.NoError(t, err)
			require.Len(t, s.calls, 1)
			assert.Equal(t, tt.wantLimit, s.calls[0].args[5])
			assert.Equal(t, at().Unix(), s.calls[0].args[2], "before in whole seconds")
			assert.Equal(t, int64(-1), s.calls[0].args[3], "the first page starts before every entry")
			assert.Empty(t, s.calls[0].args[4])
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

			s := &stub{}
			reader := newStore(t, s, newClock(at()))

			_, err := reader.Scan(t.Context(), flagSetName, at(), tt.page)
			require.ErrorIs(t, err, store.ErrInvalidPage)
			assert.Empty(t, s.calls, "a refused page asks nothing")
		})
	}
}

func TestStore_Scan_PoisonFlagSet(t *testing.T) {
	t.Parallel()

	s := &stub{}
	reader := newStore(t, s, newClock(at()))

	page, err := reader.Scan(t.Context(), "s\x00", at(), store.Page{})
	require.NoError(t, err)
	assert.Equal(t, store.KeyPage{}, page)
	assert.Empty(t, s.calls)
}

func TestStore_Errors(t *testing.T) {
	t.Parallel()

	pgErr := func(code string) error {
		return fmt.Errorf("wrapped: %w", &pgconn.PgError{Code: code, Message: `relation "secret_table" does not exist`})
	}

	tests := []struct {
		name         string
		reply        reply
		wantClass    error
		wantContains string
	}{
		{name: "a refused connection", reply: reply{err: errors.New("dial tcp secret-host:5432: refused")}, wantClass: store.ErrUnavailable},
		{name: "a reply of the server", reply: reply{err: pgErr("42501")}, wantClass: store.ErrReplied, wantContains: "42501"},
		{name: "a missing table", reply: reply{err: pgErr("42P01")}, wantClass: store.ErrReplied, wantContains: "42P01"},
		{name: "a reply with no valid code", reply: reply{err: pgErr("bad")}, wantClass: store.ErrUnexpectedReply},
		{name: "a cancelled call", reply: reply{err: fmt.Errorf("x: %w", context.Canceled)}, wantClass: context.Canceled},
		{name: "a call past its deadline", reply: reply{err: context.DeadlineExceeded}, wantClass: context.DeadlineExceeded},
		{name: "a stream that breaks", reply: reply{streamErr: errBroken}, wantClass: store.ErrUnavailable},
		{name: "a reply in the stream", reply: reply{streamErr: pgErr("57014")}, wantClass: store.ErrReplied, wantContains: "57014"},
		{name: "a row that does not scan", reply: reply{rows: [][]any{{1, 2}}}, wantClass: store.ErrUnexpectedReply},
	}

	calls := map[string]func(*postgres.Store) error{
		"counts": func(s *postgres.Store) error {
			_, err := s.Counts(context.Background(), flagSetName, store.Hour, hourStart(1), hourStart(2), nil)

			return err
		},
		"last used": func(s *postgres.Store) error {
			_, err := s.LastUsed(context.Background(), flagSetName, nil)

			return err
		},
		"scan": func(s *postgres.Store) error {
			_, err := s.Scan(context.Background(), flagSetName, at(), store.Page{})

			return err
		},
	}

	for _, tt := range tests {
		for name, run := range calls {
			t.Run(tt.name+" in "+name, func(t *testing.T) {
				t.Parallel()

				s := &stub{replies: []reply{tt.reply}}
				err := run(newStore(t, s, newClock(at())))
				require.ErrorIs(t, err, tt.wantClass)

				for _, secret := range []string{"secret", "semaphore_usage", "SELECT", "5432"} {
					assert.NotContains(t, err.Error(), secret)
				}

				if tt.wantContains != "" {
					assert.Contains(t, err.Error(), tt.wantContains)
				}

				assert.Equal(t, int(s.closed.Load()), len(s.calls)-boolToInt(tt.reply.err != nil))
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
