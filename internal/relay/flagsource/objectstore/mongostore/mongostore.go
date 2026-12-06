package mongostore

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/mongoclient"
	"github.com/blackbirdworks/semaphore/pkgs/nilguard"
	"github.com/blackbirdworks/semaphore/pkgs/poller"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

const (
	// KeySuffix ends the key of a flag set: the collection is the key without it.
	KeySuffix = ".json"

	closeTimeout = 10 * time.Second

	// componentMongoDB is the value of the component attribute of the lines of the store.
	componentMongoDB = "mongostore"
)

// The causes of a refused setting or key. None of them holds a host, a name or a credential.
var (
	// ErrURI is the cause of a URI that the driver cannot parse. The cause of the driver is dropped: it may quote a
	// part of the URI.
	ErrURI = fmt.Errorf("%w: the URI cannot be parsed", objectstore.ErrInvalidConfig)
	// ErrReadPreference is the cause of a URI that asks to read from a member that is not the primary.
	ErrReadPreference = fmt.Errorf(
		"%w: the URI asks for a read preference other than primary",
		objectstore.ErrInvalidConfig,
	)
	// ErrTLS is the cause of a TLS setting that cannot be used (a CA bundle that holds no certificate).
	ErrTLS = fmt.Errorf("%w: the TLS setting cannot be used", objectstore.ErrInvalidConfig)
	// ErrClient is the cause of a client that the driver cannot build from the setting.
	ErrClient = fmt.Errorf("%w: the MongoDB client cannot be built", objectstore.ErrInvalidConfig)
	// ErrKeyRefused is the cause of a key that is no collection name followed by ".json".
	ErrKeyRefused = errors.New("objectstore: the key is no collection name with the .json suffix")
	// ErrAccessRefused is the cause of an answer that refuses the credentials or the permission (an authentication
	// error, or "not authorized").
	ErrAccessRefused = errors.New("objectstore: MongoDB access refused")
	// ErrUnavailable is the cause of every other failure of the database: no server, a lost connection, a command
	// error. The driver error is dropped: it names the hosts.
	ErrUnavailable = errors.New("objectstore: MongoDB is not available")
	// ErrSecondary is the cause of a read that was refused because the one server of a direct connection is a
	// secondary, which can lag. It is retryable: the flag sets keep what they served.
	ErrSecondary = errors.New("objectstore: the MongoDB server is a secondary")
	// ErrUnacknowledged is the cause of a URI whose write concern is unacknowledged (w=0), for a client that
	// [Config.RequireAcknowledged] made a writer: the server's refusals would not reach the writer.
	ErrUnacknowledged = fmt.Errorf(
		"%w: the URI asks for an unacknowledged write concern (w=0), which hides refused writes",
		objectstore.ErrInvalidConfig,
	)
)

// Config is the setting of a [Store].
type Config struct {
	// Wait is the pause between two streams of [Store.Watch]; nil is a timer.
	Wait poller.Waiter
	// URI is the connection string. It holds the user and the password, and is never printed.
	URI storekit.Secret
	// Logger receives the one line about documents that are not flags. Nil discards it.
	Logger *slog.Logger
	// Tracing are the OpenTelemetry providers of the store. The driver v2 has no released stock instrumentation yet
	// (opentelemetry-go-contrib#10497), so the commands have no client span for now; the field keeps the wiring in place.
	Tracing tracing.Providers
	// Database is the database that holds the collections.
	Database string
	// Jitter returns a value in [0, 1) that spreads the pauses of the watch; nil is the random source of the system.
	Jitter func() float64
	// CABundlePEM are the certificate authorities that sign the server, instead of the system roots. It turns TLS on.
	CABundlePEM []byte
	// MinTLSVersion is the lowest TLS version of a TLS connection; zero means TLS 1.2.
	MinTLSVersion uint16
	// RequireAcknowledged refuses, in [NewClient], a URI with an unacknowledged write concern (w=0): the driver
	// answers a write that the server refused with no error then. Any other write concern passes.
	RequireAcknowledged bool
	// RequestTimeout bounds one Get from the request to the last document. Zero means
	// [storekit.DefaultCloudRequestTimeout].
	RequestTimeout time.Duration
}

// Store is an [objectstore.ObjectStore] on the collections of one MongoDB database. A key is the name of a collection
// and ".json" (flags.json reads the collection flags); the store answers with one JSON document, the flag file, built
// from every document of the collection. See [Store.Get] for the rules.
type Store struct {
	client   *mongo.Client
	logger   *slog.Logger
	database *mongo.Database
	state    *watchState
	pause    poller.Waiter
	jitter   func() float64
	grown    chan struct{}
	// watches are the cancel functions of the running watches, served the collections the store has read.
	watches   map[int]context.CancelFunc
	served    map[string]struct{}
	tracing   tracing.Providers
	name      string
	hosts     string
	timeout   time.Duration
	nextWatch int
	mu        sync.Mutex
	closed    bool
	direct    bool
	// insecure is true when the URI turns the verification of the server certificate off.
	insecure bool
}

var _ objectstore.ObjectStore = (*Store)(nil)

// InsecureTLS tells that the URI of the connection turns the verification of the server certificate off (tlsInsecure).
// The core says it once at the start and shows it in /info; the URI itself is never shown.
func (s *Store) InsecureTLS() bool { return s.insecure }

// New checks the setting and returns the store. The driver starts to monitor the servers in the background; no
// command is sent before the first Get. The reads take their own context.
func New(cfg *Config) (*Store, error) {
	dialed, err := connect(cfg)
	if err != nil {
		return nil, err
	}

	client, opts, timeout := dialed.client, dialed.opts, dialed.timeout

	return &Store{
		client: client, database: client.Database(cfg.Database), name: cfg.Database, timeout: timeout,
		tracing: cfg.Tracing, pause: cfg.Wait, jitter: cfg.Jitter, watches: map[int]context.CancelFunc{},
		served: map[string]struct{}{}, state: &watchState{}, grown: make(chan struct{}, 1),
		hosts: strings.Join(opts.Hosts, ","), direct: mongoclient.Direct(opts),
		logger:   logctx.Component(nilguard.LoggerOrDiscard(cfg.Logger), componentMongoDB),
		insecure: mongoclient.InsecureTLS(opts),
	}, nil
}

// NewClient checks the setting and returns the driver client of the connection, for a writer that is not the flag
// store (the usage exporter): the same URI, TLS setting and options as [New], and no command until the client is first
// used. The caller disconnects it. Config.Database is checked, and not used.
func NewClient(cfg *Config) (*mongo.Client, error) {
	dialed, err := connect(cfg)
	if err != nil {
		return nil, err
	}

	return dialed.client, nil
}

// dialed is a client with the options it was made from and its request timeout.
type dialed struct {
	client  *mongo.Client
	opts    *options.ClientOptions
	timeout time.Duration
}

// connect checks the setting and makes the client, with its options and its request timeout.
func connect(cfg *Config) (dialed, error) {
	switch {
	case !storekit.ValidMongoDatabase(cfg.Database):
		return dialed{}, fmt.Errorf(
			"%w: the database is not a valid MongoDB database name",
			objectstore.ErrInvalidConfig,
		)
	case cfg.RequestTimeout < 0 || cfg.RequestTimeout > storekit.MaxCloudRequestTimeout:
		return dialed{}, fmt.Errorf("%w: the request timeout is out of bounds", objectstore.ErrInvalidConfig)
	case !cfg.URI.IsSet():
		return dialed{}, fmt.Errorf("%w: the URI is required", objectstore.ErrInvalidConfig)
	}

	timeout := cfg.RequestTimeout
	if timeout == 0 {
		timeout = storekit.DefaultCloudRequestTimeout
	}

	opts, err := cfg.clientOptions(timeout)
	if err != nil {
		return dialed{}, err
	}

	if cfg.RequireAcknowledged && !opts.WriteConcern.Acknowledged() {
		return dialed{}, ErrUnacknowledged
	}

	client, err := mongo.Connect(opts)
	if err != nil {
		return dialed{}, ErrClient
	}

	return dialed{client: client, opts: opts, timeout: timeout}, nil
}

// clientOptions is the setting of the driver, see [mongoclient.Options]. Its causes are the ones of this package.
func (c *Config) clientOptions(timeout time.Duration) (*options.ClientOptions, error) {
	setting := mongoclient.TLS{CABundlePEM: c.CABundlePEM, MinVersion: c.MinTLSVersion}

	opts, err := mongoclient.Options(c.URI.Reveal(), setting, timeout)

	switch {
	case errors.Is(err, mongoclient.ErrURI):
		return nil, ErrURI
	case errors.Is(err, mongoclient.ErrReadPreference):
		return nil, ErrReadPreference
	case err != nil:
		return nil, ErrTLS
	}

	// Seam of the command spans: when the stock OpenTelemetry instrumentation of driver v2 is released, attach its
	// monitor here with opts.SetMonitor, built from c.Tracing, with the command attribute off and the message of a
	// failed command replaced (the server quotes the command in it). Until then MongoDB commands have no client span.
	// Upstream: https://github.com/open-telemetry/opentelemetry-go-contrib/issues/10497

	return opts, nil
}

// Format implements [fmt.Formatter]: every verb prints the database and nothing of the setting.
func (s *Store) Format(f fmt.State, _ rune) {
	_, _ = f.Write([]byte("MongoStore{" + s.name + "}"))
}

// Close disconnects from the servers.
func (s *Store) Close(ctx context.Context) error {
	s.mu.Lock()
	s.closed = true

	for _, cancel := range s.watches {
		cancel()
	}

	s.mu.Unlock()

	ctx, cancel := context.WithTimeout(ctx, closeTimeout)
	defer cancel()

	err := s.client.Disconnect(ctx)
	if err != nil {
		return fmt.Errorf("mongodb disconnect: %w", ErrUnavailable)
	}

	return nil
}

// CloseIdleConnections does nothing: the driver owns its pool and closes the idle connections by itself.
func (*Store) CloseIdleConnections() {}

// CollectionOf is the collection of a key, and false for a key that names none: the key is the name of the collection
// and [KeySuffix].
func (s *Store) CollectionOf(key string) (string, bool) {
	name, found := strings.CutSuffix(key, KeySuffix)

	return name, found && storekit.ValidMongoCollection(s.name, name)
}

// Get implements [objectstore.ObjectStore]. The answer is the flag file of the collection.
//
//   - The ETag is the SHA-256 of that document, so an unchanged collection is [objectstore.ErrNotModified]. The
//     document is rebuilt with its names in order: documents that differ only in the order of their fields, or in
//     the order they are read, give the same ETag.
//   - MongoDB keeps no modification time for a collection, and the time of a replica would differ between readers:
//     Modified is the zero time, the same for every reader.
//   - A collection that does not exist is [objectstore.ErrNotFound]; one that exists and holds no document is the
//     empty flag set.
//   - The collection is read with one find, sorted by _id, in the one consistent view the server gives that command. A
//     change while the batches are read can tear the answer; the next poll reads the new state.
func (s *Store) Get(ctx context.Context, req objectstore.GetRequest) (objectstore.Object, error) {
	collection, ok := s.CollectionOf(req.Key)
	if !ok {
		return objectstore.Object{}, &objectstore.FetchError{Err: ErrKeyRefused, Reason: objectstore.ReasonDenied}
	}

	if req.VersionID != "" {
		return objectstore.Object{}, objectstore.ErrNotFound // a collection keeps no versions
	}

	limit := max(req.Limit, 0)

	s.serve(collection)

	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	if s.direct {
		// a direct connection reads the one server it names, whatever its role: a secondary can lag
		err := mongoclient.RequirePrimary(ctx, s.database)
		if err != nil {
			return objectstore.Object{}, classify(ctx, err)
		}
	}

	set, err := s.read(ctx, collection, limit)
	if err != nil {
		return objectstore.Object{}, err
	}

	sum := sha256.Sum256(set.body)
	etag := hex.EncodeToString(sum[:])

	switch {
	case req.ETag == etag:
		return objectstore.Object{}, objectstore.ErrNotModified
	case int64(len(set.body)) > limit:
		return objectstore.Object{}, objectstore.ErrTooLarge
	}

	set.report(logctx.With(ctx, s.logger), s.name, collection)

	return objectstore.Object{Bytes: set.body, ETag: etag}, nil
}

// read reads the documents of the collection and assembles the flag set file.
func (s *Store) read(ctx context.Context, collection string, limit int64) (*flagSet, error) {
	cursor, err := s.database.Collection(collection).Find(ctx, bson.D{},
		options.Find().SetSort(bson.D{{Key: idField, Value: 1}}))
	if err != nil {
		return nil, classify(ctx, err)
	}

	defer func() { _ = cursor.Close(ctx) }()

	builder := newBuilder(limit)

	for cursor.Next(ctx) {
		err = builder.add(cursor.Current)
		if err != nil {
			return nil, err
		}
	}

	err = cursor.Err()
	if err != nil {
		return nil, classify(ctx, err)
	}

	if builder.documents == 0 {
		exists, existsErr := s.exists(ctx, collection)
		if existsErr != nil {
			return nil, existsErr
		}

		if !exists {
			return nil, objectstore.ErrNotFound
		}
	}

	return builder.finish()
}

// exists tells whether the collection exists. It is asked for an empty answer only: the find answers the same for an
// empty collection and for one that is not there. With authorizedCollections the answer needs no privilege other than
// the one on the collection.
func (s *Store) exists(ctx context.Context, collection string) (bool, error) {
	names, err := s.database.ListCollectionNames(ctx, bson.D{{Key: "name", Value: collection}},
		options.ListCollections().SetAuthorizedCollections(true))
	if err != nil {
		return false, classify(ctx, err)
	}

	return len(names) > 0, nil
}
