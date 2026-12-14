package mongostore_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/mongostore"
	"github.com/blackbirdworks/semaphore/testhelpers/mongofake"
)

// The rules of how the store drives the MongoDB client, seen from the commands that reach the server.

func TestMongoStore_Get_DuplicateOrderOfID(t *testing.T) {
	t.Parallel()

	srv, store := fakeStore(t, nil)

	// the document with the greater _id is stored first: only the sort by _id makes it the last one read
	srv.Set(database, collection,
		flagDoc(2, "a", bson.E{Key: "from", Value: "later"}),
		flagDoc(1, "a", bson.E{Key: "from", Value: "earlier"}),
	)

	obj, err := read(t.Context(), store, keyFlags, "")
	require.NoError(t, err)
	assert.JSONEq(t, `{"a":{"from":"later"}}`, string(obj.Bytes))
}

func TestMongoStore_Get_LimitStopsTheRead(t *testing.T) {
	t.Parallel()

	const count = 450 // several batches of the server

	srv, store := fakeStore(t, nil)

	docs := make([]bson.D, 0, count)
	for i := range count {
		docs = append(docs, flagDoc(i, fmt.Sprintf("flag-%03d", i)))
	}

	srv.Set(database, collection, docs...)

	_, err := store.Get(t.Context(), objectstore.GetRequest{Key: keyFlags, Limit: 20})
	require.ErrorIs(t, err, objectstore.ErrTooLarge)

	assert.NotContains(t, srv.Commands(), "getMore flags.flags", "no batch is read after the limit is passed")
	assert.Equal(t, 0, srv.OpenCursors(), "the cursor that was left is closed")
}

func TestMongoStore_Get_LimitCountsAReplacedDocumentOnce(t *testing.T) {
	t.Parallel()

	srv, store := fakeStore(t, nil)

	big := flagDoc(1, "a", bson.E{Key: "text", Value: strings.Repeat("x", 200)})
	srv.Set(database, collection, big)

	alone, err := read(t.Context(), store, keyFlags, "")
	require.NoError(t, err)

	// a second document of the flag replaces the first: the file is smaller than the limit (the size of the first
	// file), and the size of the replaced document is not counted with the new one
	srv.Set(database, collection, big, flagDoc(2, "a", bson.E{Key: "text", Value: "y"}))

	obj, err := store.Get(t.Context(), objectstore.GetRequest{Key: keyFlags, Limit: int64(len(alone.Bytes))})
	require.NoError(t, err)
	assert.JSONEq(t, `{"a":{"text":"y"}}`, string(obj.Bytes))
}

func TestMongoStore_Get_NoRetryByTheDriver(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		srv := mongofake.NewInMemory(t)
		srv.Set(database, collection, goffDocs()...)
		srv.InjectOn("find", mongofake.FaultShutdown) // a failure that the driver would retry if its retries were on

		store := storeOn(t, srv.URI(), func(cfg *mongostore.Config) { cfg.DialContext = srv.DialContext })

		_, err := read(t.Context(), store, keyFlags, "")
		require.Error(t, err)

		var finds int

		for _, command := range srv.Commands() {
			if command == "find flags.flags" {
				finds++
			}
		}

		assert.Equal(t, 1, finds, "one Get is one find: the reader owns the retries")
	})
}

func TestMongoStore_Get_TimerOfTheDriver(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		srv := mongofake.NewInMemory(t)
		srv.Set(database, collection, goffDocs()...)

		// driver v2 has no socket timeout (the URI option is read and never applied): the timer that ends a held read
		// is the deadline of the request
		store := storeOn(t, srv.URI(), func(cfg *mongostore.Config) {
			cfg.RequestTimeout = time.Second
			cfg.DialContext = srv.DialContext
		})

		// a first read connects, so that the deadline of the second ends a read that the server holds, not the
		// connecting
		_, err := read(t.Context(), store, keyFlags, "")
		require.NoError(t, err)

		release := make(chan struct{})
		defer close(release)

		srv.Hold(func(ctx context.Context) error {
			select {
			case <-ctx.Done():
				return fmt.Errorf("held: %w", ctx.Err())
			case <-release:
				return context.Canceled
			}
		})

		ctx := t.Context()

		_, err = read(ctx, store, keyFlags, "")
		require.NoError(t, ctx.Err())
		require.ErrorIs(t, err, context.DeadlineExceeded)

		fetch, ok := errors.AsType[*objectstore.FetchError](err)
		require.True(t, ok)
		assert.Equal(t, objectstore.ReasonError, fetch.Reason)
		assert.True(t, fetch.Retryable)
	})
}
