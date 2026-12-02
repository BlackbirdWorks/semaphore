package mongostore_test

import (
	"context"
	"time"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/mongostore"
)

const limit = 1 << 20

// read is one Get at the size limit of the tests.
func read(ctx context.Context, store *mongostore.Store, key, etag string) (objectstore.Object, error) {
	return store.Get(ctx, objectstore.GetRequest{Key: key, ETag: etag, Limit: limit})
}

func timeFixed() time.Time { return time.Date(2026, 12, 2, 10, 0, 0, 0, time.UTC) }
