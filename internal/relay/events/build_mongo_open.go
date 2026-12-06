package events

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/mongostore"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/mongoschema"
)

// mongoCloseTimeout bounds the disconnect of the client of a reader.
const mongoCloseTimeout = 10 * time.Second

// errMongoNoClient is the error of a dial that gave neither a client nor an error.
var errMongoNoClient = errors.New("events: the mongodb dial gave no client")

// mongoReaderClient is the client of a reader, with the close that [DialWithin] needs.
type mongoReaderClient struct{ client *mongo.Client }

// Close disconnects the client. It is the close of [DialWithin], for a dial that finished after its caller left.
func (c mongoReaderClient) Close() { disconnect(context.Background(), c.client) }

// disconnect disconnects the client within [mongoCloseTimeout], whatever the state of ctx. Its failure changes nothing:
// the connections are released either way.
func disconnect(ctx context.Context, client *mongo.Client) {
	closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), mongoCloseTimeout)
	defer cancel()

	_ = client.Disconnect(closeCtx)
}

// openMongoStore opens the reader store of a mongodb exporter: it makes a client of its own on the connection of the
// entry (from the URI that the build resolved) and reads the collections of its prefix in the database of the entry. A
// client does not connect when it is made, so the open pings the server within its context: a database that is down
// fails the open (and the client is disconnected), not the first query. The client is disconnected with the reader. The
// reads that follow run on the context of the request, each bound by readTimeout (the request timeout of the
// connection). The commands carry no client span, as the client of the
// exporter and of the flag source of the connection carry none.
func openMongoStore(
	newClient func() (*mongo.Client, error), database, prefix string, now func() time.Time, readTimeout time.Duration,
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

		err := reader.client.Ping(ctx, nil)
		if err != nil {
			// the error of a ping can quote the address: only its class is kept
			return nil, nil, fmt.Errorf("ping: %w", mongoschema.Reduce(err))
		}

		usageStore, err := mongostore.New(
			mongostore.DatabaseFind(reader.client.Database(database)),
			prefix,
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
