package postgresstore_test

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/testhelpers/pgfake"
)

// The size limit bounds the read: what the server sends and what the relay holds.

// sharedRows are count rows that share one config of the size, so that a big table costs one copy of the value.
func sharedRows(count, size int) []pgfake.Row {
	config := `{"text":"` + strings.Repeat("x", size) + `"}`
	rows := make([]pgfake.Row, 0, count)

	for i := range count {
		rows = append(rows, pgfake.Row{Name: fmt.Sprintf("flag-%04d", i), Config: &config})
	}

	return rows
}

func TestPostgresStore_Get_LimitStopsTheTransfer(t *testing.T) {
	t.Parallel()

	const (
		count = 2000
		size  = 100 << 10 // 200 MB for the table: far more than the sockets can hold
	)

	srv, store := fakeStore(t, nil)
	srv.Set("", table, sharedRows(count, size)...)

	_, err := store.Get(t.Context(), objectstore.GetRequest{Key: keyFlags, Limit: 3 * size})
	require.ErrorIs(t, err, objectstore.ErrTooLarge)

	assert.Less(t, srv.RowsSent(), count/2, "the answer is not read to its end: the query is cancelled at the limit")

	// the connection that was cut is not used again: the next read opens a new one
	srv.Set("", table, goffRows()...)

	obj, err := read(t.Context(), store, keyFlags, "")
	require.NoError(t, err)
	assert.JSONEq(t, goffWant, string(obj.Bytes))
	assert.Len(t, srv.StartupParams(), 2, "the cut connection and the new one (the cancel request has no start)")
}

func TestPostgresStore_Get_ValueOverTheLimitIsNotSent(t *testing.T) {
	t.Parallel()

	srv, store := fakeStore(t, nil)
	srv.Set("", table, sharedRows(1, 5<<20)...)

	_, err := store.Get(t.Context(), objectstore.GetRequest{Key: keyFlags, Limit: 1000})
	require.ErrorIs(t, err, objectstore.ErrTooLarge)
	assert.Zero(t, srv.ConfigBytesSent(), "a config over the limit leaves the server as NULL")
}

func TestPostgresStore_Get_ValueAtTheLimitIsSent(t *testing.T) {
	t.Parallel()

	srv, store := fakeStore(t, nil)
	srv.Set("", table, pgfake.JSON(flagA, "{}"))

	// the value of one row is at most the limit: a config of two bytes is read at a limit of two
	obj, err := store.Get(t.Context(), objectstore.GetRequest{Key: keyFlags, Limit: 2 * 4})
	require.NoError(t, err)
	assert.JSONEq(t, wantOneFlag, string(obj.Bytes))
	assert.Equal(t, 2, srv.ConfigBytesSent())
}

// The check while the rows are read, seen from a read that holds the ETag of the table: a table that is over the limit
// never gets to the comparison of the ETag, whatever the ETag is.
func TestPostgresStore_Get_LimitIsCheckedWhileReading(t *testing.T) {
	t.Parallel()

	srv, store := fakeStore(t, nil)
	srv.Set("", table, goffRows()...)

	held, err := read(t.Context(), store, keyFlags, "")
	require.NoError(t, err)

	// the members of the file are its names and definitions with two quotes and a colon each; the file adds its braces
	// and the commas
	members := int64(len(goffWant)) - 3

	tests := []struct {
		wantErr error
		name    string
		limit   int64
	}{
		{name: "one byte under the members", limit: members - 1, wantErr: objectstore.ErrTooLarge},
		{name: "the members and no more", limit: members, wantErr: objectstore.ErrNotModified},
		{name: "a limit over twice the members", limit: 3 * members, wantErr: objectstore.ErrNotModified},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			_, getErr := store.Get(
				t.Context(),
				objectstore.GetRequest{Key: keyFlags, ETag: held.ETag, Limit: tcase.limit},
			)
			require.ErrorIs(t, getErr, tcase.wantErr)
		})
	}
}

// A flag name in two rows counts once: the size of the row that is replaced is taken off the size of the file.
func TestPostgresStore_Get_LimitCountsAReplacedRowOnce(t *testing.T) {
	t.Parallel()

	const final = `{"a":{"text":"z"}}`

	srv, store := fakeStore(t, nil)
	srv.Set("", table,
		pgfake.JSON(flagA, `{"text":"`+strings.Repeat("y", 250)+`"}`), // sorts before the next one: it is replaced
		pgfake.JSON(flagA, `{"text":"z"}`),
	)

	obj, err := store.Get(t.Context(), objectstore.GetRequest{Key: keyFlags, Limit: 265})
	require.NoError(t, err)
	assert.JSONEq(t, final, string(obj.Bytes))
}

// A value over the limit also ends the transfer of the rows after it.
func TestPostgresStore_Get_ValueOverTheLimitStopsTheTransfer(t *testing.T) {
	t.Parallel()

	const count = 2000

	srv, store := fakeStore(t, nil)
	srv.Set("", table, append(sharedRows(1, 5<<20), sharedRows(count, 100<<10)[1:]...)...)

	_, err := store.Get(t.Context(), objectstore.GetRequest{Key: keyFlags, Limit: 300 << 10})
	require.ErrorIs(t, err, objectstore.ErrTooLarge)
	assert.Less(t, srv.RowsSent(), count/2)
}
