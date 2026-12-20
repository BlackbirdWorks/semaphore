package mongoexporter

import (
	"context"
	"time"

	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/blackbirdworks/semaphore/internal/errlog"
)

// closeTimeout bounds the disconnect of the client.
const closeTimeout = 10 * time.Second

// Database is what the exporter needs of a MongoDB database: two calls on a collection, and the end of its use.
// [ClientDatabase] is the one of the relay; a test stands in for it with a stub that records the calls.
type Database interface {
	// BulkWrite runs the models on the collection, unordered. A failure of some of them is a
	// [mongo.BulkWriteException] that names them by index.
	BulkWrite(ctx context.Context, collection string, models []mongo.WriteModel) error
	// CreateIndexes creates the indexes on the collection; one that exists with the same definition is left alone.
	CreateIndexes(ctx context.Context, collection string, models []mongo.IndexModel) error
	// Close releases the connections.
	Close()
}

// ClientDatabase is the [Database] of a client of the driver. Closing it disconnects the client.
type ClientDatabase struct {
	client *mongo.Client
	db     *mongo.Database
}

// NewDatabase is the [Database] of the named database of the client.
func NewDatabase(client *mongo.Client, name string) ClientDatabase {
	return ClientDatabase{client: client, db: client.Database(name)}
}

// BulkWrite runs the models as one unordered bulk write. An unacknowledged result is [ErrUnacknowledged].
func (d ClientDatabase) BulkWrite(ctx context.Context, collection string, models []mongo.WriteModel) error {
	result, err := d.db.Collection(collection).BulkWrite(ctx, models, options.BulkWrite().SetOrdered(false))
	if err != nil {
		return wrapped(err)
	}

	// an unacknowledged write (w=0) gets no error for a bulk that the server refused: the counts are not stored
	if result != nil && !result.Acknowledged {
		return ErrUnacknowledged
	}

	return nil
}

// CreateIndexes creates the indexes in one command.
func (d ClientDatabase) CreateIndexes(ctx context.Context, collection string, models []mongo.IndexModel) error {
	_, err := d.db.Collection(collection).Indexes().CreateMany(ctx, models)

	return wrapped(err)
}

// Close disconnects the client. Its failure changes nothing: the connections are released either way.
func (d ClientDatabase) Close() {
	ctx, cancel := context.WithTimeout(context.Background(), closeTimeout)
	defer cancel()

	errlog.Warn(ctx, "Disconnect", d.client.Disconnect(ctx))
}

// wrapped keeps the error of the driver for [errors.Is] and [errors.As] and adds nothing to it.
func wrapped(err error) error {
	if err == nil {
		return nil
	}

	return err
}
