package mongodbretriever

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"sync"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/urlredact"
	"github.com/blackbirdworks/semaphore/retriever"
)

const closeTimeout = 10 * time.Second

var (
	errDatabaseConnectionIsNot = errors.New("database connection is not initialized")
)

var _ retriever.InitializableRetriever = (*Retriever)(nil)

// Retriever is a configuration struct for a MongoDB connection and Collection.
type Retriever struct {
	dbConnection *mongo.Database
	dbClient     *mongo.Client
	// MongoDB connection URI
	URI string
	// Mongodb database where flags collection is
	Database string
	// Mongodb collection where flag definitions are stored
	Collection string
	status     string
	// mu guards the connection: Shutdown can run while a Retrieve (a forced refresh) is still in flight.
	mu sync.RWMutex
}

// Init is initializing the retriever to start fetching the flags configuration.
func (r *Retriever) Init(_ context.Context, _ *string) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.dbConnection == nil {
		r.status = retriever.RetrieverNotReady

		client, err := mongo.Connect(options.Client().ApplyURI(r.URI))
		if err != nil {
			r.status = retriever.RetrieverError

			return fmt.Errorf("connecting to MongoDB: %w", urlredact.RedactURLError(err))
		}

		r.dbClient = client
		r.dbConnection = client.Database(r.Database)
		r.status = retriever.RetrieverReady
	}

	return nil
}

// Status returns the current status of the retriever.
func (r *Retriever) Status() retriever.Status {
	if r == nil {
		return retriever.RetrieverNotReady
	}

	r.mu.RLock()
	defer r.mu.RUnlock()

	if r.status == "" {
		return retriever.RetrieverNotReady
	}

	return r.status
}

// Shutdown disconnects the retriever from Mongodb instance.
func (r *Retriever) Shutdown(ctx context.Context) error {
	r.mu.Lock()

	client := r.dbClient
	// the client is dropped whatever the outcome of the disconnection: the retriever can not be used anymore
	r.dbClient = nil
	r.dbConnection = nil
	r.status = retriever.RetrieverNotReady
	r.mu.Unlock()

	if client == nil {
		return nil
	}

	// the disconnection runs without the lock: it waits for the network, and Status and Retrieve must not wait for it
	err := client.Disconnect(ctx)
	if err != nil {
		return fmt.Errorf("disconnect MongoDB: %w", err)
	}

	return nil
}

// Retrieve Reads flag configuration from mongodb and returns it
// if a document does not comply with the specification it will be ignored.
func (r *Retriever) Retrieve(ctx context.Context) ([]byte, error) {
	r.mu.RLock()
	dbConnection := r.dbConnection
	r.mu.RUnlock()

	if dbConnection == nil {
		return nil, errDatabaseConnectionIsNot
	}

	// DefaultDocumentM keeps the v1 decoding: a nested document is a bson.M, as the document itself.
	coll := dbConnection.Collection(r.Collection,
		options.Collection().SetBSONOptions(&options.BSONOptions{OmitZeroStruct: true, DefaultDocumentM: true}))

	cursor, err := coll.Find(ctx, bson.D{})
	if err != nil {
		return nil, fmt.Errorf("find MongoDB documents: %w", err)
	}
	defer func() {
		closeCtx, closeCancel := context.WithTimeout(context.WithoutCancel(ctx), closeTimeout)
		defer closeCancel()

		//nolint:errcheck // best-effort cursor/stream close on return
		_ = cursor.Close(closeCtx)
	}()

	ffDocs := make(map[string]bson.M)

	for cursor.Next(ctx) {
		var doc bson.M

		decodeErr := cursor.Decode(&doc)
		if decodeErr != nil {
			return nil, fmt.Errorf("decode MongoDB document: %w", decodeErr)
		}

		if val, ok := doc["flag"]; ok {
			delete(doc, "flag")

			if str, isString := val.(string); isString {
				ffDocs[str] = doc
			} else {
				logctx.From(ctx).ErrorContext(ctx, "flag key does not have a string as value")
			}
		} else {
			logctx.From(ctx).ErrorContext(ctx, "no 'flag' entry found")
		}
	}

	// A cursor that stops on an error ends the loop like one that is exhausted: without this check a failed getMore
	// would hand on the flags read so far as if they were all of them.
	err = cursor.Err()
	if err != nil {
		return nil, fmt.Errorf("iterate MongoDB documents: %w", err)
	}

	flags, err := json.Marshal(ffDocs, jsonkit.Wire())
	if err != nil {
		return nil, fmt.Errorf("marshal MongoDB flags: %w", err)
	}

	return flags, nil
}

// OutputFormat declares that this retriever always returns JSON-encoded data,
// so the manager can pick the JSON parser regardless of the global FileFormat.
func (*Retriever) OutputFormat() string {
	return "json"
}
