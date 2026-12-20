package events

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/blackbirdworks/semaphore/internal/errlog"
	"github.com/blackbirdworks/semaphore/internal/usagekit/mongoschema"
	"github.com/blackbirdworks/semaphore/pkgs/panicguard"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/mongostore"
)

// mongoCloseTimeout bounds the disconnect of the client of a reader.
const mongoCloseTimeout = 10 * time.Second

// errMongoNoClient is the error of a dial that gave neither a client nor an error.
var errMongoNoClient = errors.New("events: the mongodb dial gave no client")

// MongoReaderClient is what the usage reader of a mongodb exporter needs of a client: a ping, the find of the
// collections of its database and the disconnect.
type MongoReaderClient interface {
	Ping(ctx context.Context) error
	Find(
		ctx context.Context, collection string, filter bson.D, opts *options.FindOptionsBuilder,
	) (*mongo.Cursor, error)
	Disconnect(ctx context.Context) error
}

// mongoDriver is the [MongoReaderClient] of the driver's client, on the database of the entry.
type mongoDriver struct {
	client *mongo.Client
	find   mongostore.FindFunc
}

// mongoReaderClient is the client of a reader, with the close that [DialWithin] needs.
type mongoReaderClient struct{ client MongoReaderClient }

func (d mongoDriver) Ping(ctx context.Context) error {
	err := d.client.Ping(ctx, nil)
	if err != nil {
		return fmt.Errorf("ping mongo: %w", err)
	}

	return nil
}

func (d mongoDriver) Find(
	ctx context.Context, collection string, filter bson.D, opts *options.FindOptionsBuilder,
) (*mongo.Cursor, error) {
	cursor, err := d.find(ctx, collection, filter, opts)
	if err != nil {
		return nil, fmt.Errorf("find in collection %q: %w", collection, err)
	}

	return cursor, nil
}

func (d mongoDriver) Disconnect(ctx context.Context) error {
	err := d.client.Disconnect(ctx)
	if err != nil {
		return fmt.Errorf("disconnect mongo: %w", err)
	}

	return nil
}

// driverReader makes the client of a reader with the driver, on the database of the entry.
func driverReader(newClient func() (*mongo.Client, error), database string) func() (MongoReaderClient, error) {
	return func() (MongoReaderClient, error) {
		client, err := newClient()
		if err != nil {
			return nil, err
		}

		if client == nil {
			return nil, errMongoNoClient
		}

		return mongoDriver{client: client, find: mongostore.DatabaseFind(client.Database(database))}, nil
	}
}

// Close disconnects the client. It is the close of [DialWithin], for a dial that finished after its caller left.
func (c mongoReaderClient) Close() { disconnect(context.Background(), c.client) }

// disconnect disconnects the client and waits at most [mongoCloseTimeout] for it, whatever the state of ctx. The
// driver's Disconnect does not honour its context while it waits for the monitor of the server: a monitor that is in
// the middle of a handshake with a server that never answers ends only when the connect timeout of the client does (60
// seconds were seen with connectTimeoutMS=60000). So the wait is bounded here, and the driver ends the monitor by
// itself later; the connections of the pool are closed at the bound either way. Its failure changes nothing.
func disconnect(ctx context.Context, client MongoReaderClient) {
	closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), mongoCloseTimeout)
	defer cancel()

	done := make(chan struct{})

	go func() {
		defer close(done)

		// a panic of the driver must not take the process down from a goroutine nobody waits for
		defer func() {
			if v := recover(); v != nil {
				panicguard.Report(ctx, "recovered panic", v)
			}
		}()

		errlog.Warn(ctx, "Disconnect", client.Disconnect(closeCtx))
	}()

	select {
	case <-done:
	case <-closeCtx.Done():
	}
}

// openMongoStore opens the reader store of a mongodb exporter: it makes a client of its own on the connection of the
// entry (from the URI that the build resolved) and reads the collections of its prefix in the database of the entry. A
// client does not connect when it is made, so the open pings the server within its context: a database that is down
// fails the open (and the client is disconnected), not the first query. The client is disconnected with the reader. The
// reads that follow run on the context of the request, each bound by readTimeout (the request timeout of the
// connection). The commands carry no client span, as the client of the
// exporter and of the flag source of the connection carry none.
func openMongoStore(
	newClient func() (MongoReaderClient, error), prefix string, now func() time.Time, readTimeout time.Duration,
) openUsageStore {
	dial := func() (mongoReaderClient, error) {
		client, err := newClient()
		if err != nil {
			return mongoReaderClient{}, err
		}

		if client == nil {
			return mongoReaderClient{}, errMongoNoClient
		}

		return mongoReaderClient{client: client}, nil
	}

	return func(ctx context.Context) (usage.Store, io.Closer, error) {
		dialed := DialWithin(ctx, dial)
		if dialed.Err != nil {
			return nil, nil, fmt.Errorf("dial: %w", dialed.Err)
		}

		reader := dialed.Client

		// every exit but the success disconnects the client, a panic of the driver or of the adapter included
		opened := false

		defer func() {
			if !opened {
				disconnect(ctx, reader.client)
			}
		}()

		err := reader.client.Ping(ctx)
		if err != nil {
			// the error of a ping can quote the address: only its class is kept
			return nil, nil, fmt.Errorf("ping: %w", mongoschema.Reduce(err))
		}

		usageStore, err := mongostore.New(
			reader.client.Find,
			mongostore.WithKeyPrefix(prefix),
			mongostore.WithNow(now),
			mongostore.WithReadTimeout(readTimeout),
		)
		if err != nil {
			return nil, nil, fmt.Errorf("usage store: %w", err)
		}

		opened = true

		return usageStore, closeFunc(func() error {
			disconnect(ctx, reader.client)

			return nil
		}), nil
	}
}
