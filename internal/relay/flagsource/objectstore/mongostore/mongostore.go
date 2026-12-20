package mongostore

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strings"
	"sync"
	"time"

	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/blackbirdworks/semaphore/internal/errlog"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
	"github.com/blackbirdworks/semaphore/pkgs/cloudtimeout"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/mongoclient"
	"github.com/blackbirdworks/semaphore/pkgs/nilguard"
	"github.com/blackbirdworks/semaphore/pkgs/poller"
	"github.com/blackbirdworks/semaphore/pkgs/storename"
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

var _ objectstore.ObjectStore = (*Store)(nil)

// Config is the setting of a [Store]. The fields are in the order the struct is laid out in memory.
type Config struct {
	// Tracing are the OpenTelemetry providers of the store. The driver v2 has no released stock instrumentation yet
	// (opentelemetry-go-contrib#10497), so the commands have no client span for now; the field keeps the wiring in place.
	Tracing tracing.Providers
	// Wait is the pause between two streams of [Store.Watch]; nil is a timer.
	Wait poller.Waiter
	// Logger receives the lines about the collections (documents that are not flags, a change of read mode). Nil
	// discards them.
	Logger *slog.Logger
	// Jitter returns a value in [0, 1) that spreads the pauses of the watch; nil is the random source of the system.
	Jitter func() float64
	// DialContext opens the TCP connections of the MongoDB client; nil uses the default dialer of the driver.
	DialContext func(ctx context.Context, network, address string) (net.Conn, error)
	// Client holds optional MongoDB client settings decoded strictly by [mongoclient.ApplyClient].
	Client map[string]any
	// URI is the connection string. It holds the user and the password, and is never printed.
	URI storekit.Secret
	// Database is the database that holds the collections.
	Database string
	// CABundlePEM are the certificate authorities that sign the server, instead of the system roots. It turns TLS on.
	CABundlePEM []byte
	// Timing sets the overlap, the backstop interval and the clock of the incremental reads (see package doc). The zero
	// value is the default; the mode is always the count compare.
	Timing deltaset.Config
	// RequestTimeout bounds one Get from the request to the last document. Zero means
	// [cloudtimeout.Default].
	RequestTimeout time.Duration
	// MinTLSVersion is the lowest TLS version of a TLS connection; zero means TLS 1.2.
	MinTLSVersion uint16
	// RequireAcknowledged refuses, in [NewClient], a URI with an unacknowledged write concern (w=0): the driver
	// answers a write that the server refused with no error then. Any other write concern passes.
	RequireAcknowledged bool
	// InsecureSkipVerify turns the check of the server certificate off (tls.insecureSkipVerify); the connection must use
	// TLS. A URI that turns it off is refused.
	InsecureSkipVerify bool
}

// Store is an [objectstore.ObjectStore] on the collections of one MongoDB database. A key is the name of a collection
// and ".json" (flags.json reads the collection flags); the store answers with one JSON document, the flag file, built
// from every document of the collection. See [Store.Get] for the rules.
type Store struct {
	tracing    tracing.Providers
	files      map[string]*fileState
	served     map[string]struct{}
	state      *watchState
	pause      poller.Waiter
	jitter     func() float64
	grown      chan struct{}
	watches    map[int]context.CancelFunc
	group      *deltaset.Group
	elapsed    func() time.Duration
	logger     *slog.Logger
	client     *mongo.Client
	database   *mongo.Database
	hosts      string
	name       string
	backstop   time.Duration
	overlap    int64
	timeout    time.Duration
	nextWatch  int
	mu         sync.Mutex
	closed     bool
	noSnapshot bool
	direct     bool
	insecure   bool
}

// dialed is a client with the options it was made from and its request timeout.
type dialed struct {
	client  *mongo.Client
	opts    *options.ClientOptions
	timeout time.Duration
}

type dialerFunc func(context.Context, string, string) (net.Conn, error)

// New checks the setting and returns the store. The driver starts to monitor the servers in the background; no
// command is sent before the first Get. The reads take their own context.
func New(cfg *Config) (*Store, error) {
	conn, err := connect(cfg)
	if err != nil {
		return nil, err
	}

	client, opts, timeout := conn.client, conn.opts, conn.timeout

	timing := cfg.Timing
	timing.Mode = deltaset.CountMode
	timing.BackstopEvery = cmp.Or(timing.BackstopEvery, defaultBackstop)

	group, err := deltaset.NewGroup(timing)
	if err != nil {
		return nil, fmt.Errorf("mongostore: %w", err)
	}

	timing = timing.WithDefaults()

	return &Store{
		group: group, elapsed: timing.Elapsed, backstop: timing.BackstopEvery, overlap: timing.Overlap.Milliseconds(),
		files:  map[string]*fileState{},
		client: client, database: client.Database(cfg.Database), name: cfg.Database, timeout: timeout,
		tracing: cfg.Tracing, pause: cfg.Wait, jitter: cfg.Jitter, watches: map[int]context.CancelFunc{},
		served: map[string]struct{}{}, state: &watchState{}, grown: make(chan struct{}, 1),
		hosts: strings.Join(opts.Hosts, ","), direct: mongoclient.Direct(opts),
		logger:   logctx.Component(nilguard.LoggerOrDiscard(cfg.Logger), componentMongoDB),
		insecure: mongoclient.InsecureTLS(opts),
	}, nil
}

// InsecureTLS tells that the connection turns the verification of the server certificate off (tls.insecureSkipVerify).
// The core says it once at the start and shows it in /info.
func (s *Store) InsecureTLS() bool { return s.insecure }

// NewClient checks the setting and returns the driver client of the connection, for a writer that is not the flag
// store (the usage exporter): the same URI, TLS setting and options as [New], and no command until the client is first
// used. The caller disconnects it. Config.Database is checked, and not used.
func NewClient(cfg *Config) (*mongo.Client, error) {
	conn, err := connect(cfg)
	if err != nil {
		return nil, err
	}

	return conn.client, nil
}

// connect checks the setting and makes the client, with its options and its request timeout.
func connect(cfg *Config) (dialed, error) {
	switch {
	case !storename.ValidMongoDatabase(cfg.Database):
		return dialed{}, fmt.Errorf(
			"%w: the database is not a valid MongoDB database name",
			objectstore.ErrInvalidConfig,
		)
	case cfg.RequestTimeout < 0 || cfg.RequestTimeout > storekit.MaxCloudRequestTimeout:
		return dialed{}, fmt.Errorf("%w: the request timeout is out of bounds", objectstore.ErrInvalidConfig)
	case cfg.URI.IsZero():
		return dialed{}, fmt.Errorf("%w: the URI is required", objectstore.ErrInvalidConfig)
	}

	timeout := cfg.RequestTimeout
	if timeout == 0 {
		timeout = cloudtimeout.Default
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
	setting := mongoclient.TLS{
		CABundlePEM: c.CABundlePEM, MinVersion: c.MinTLSVersion, InsecureSkipVerify: c.InsecureSkipVerify,
	}

	opts, err := mongoclient.Options(c.URI.Reveal(), setting, timeout)

	switch {
	case errors.Is(err, mongoclient.ErrURI):
		return nil, ErrURI
	case errors.Is(err, mongoclient.ErrReadPreference):
		return nil, ErrReadPreference
	case errors.Is(err, mongoclient.ErrInsecureURI), errors.Is(err, mongoclient.ErrInsecureWithoutTLS):
		return nil, fmt.Errorf("%w: %w", objectstore.ErrInvalidConfig, err)
	case err != nil:
		return nil, ErrTLS
	}

	err = mongoclient.ApplyClient(opts, c.Client)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", objectstore.ErrInvalidConfig, err)
	}

	if c.DialContext != nil {
		opts.SetDialer(dialerFunc(c.DialContext))
	}

	// Seam of the command spans: when the stock OpenTelemetry instrumentation of driver v2 is released, attach its
	// monitor here with opts.SetMonitor, built from c.Tracing, with the command attribute off and the message of a
	// failed command replaced (the server quotes the command in it). Until then MongoDB commands have no client span.
	// Upstream: https://github.com/open-telemetry/opentelemetry-go-contrib/issues/10497

	return opts, nil
}

// Format implements [fmt.Formatter]: every verb prints the database and nothing of the setting.
func (s *Store) Format(f fmt.State, _ rune) {
	errlog.Debug(context.Background(), "Write", errlog.Err(f.Write([]byte("MongoStore{"+s.name+"}"))))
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

func (d dialerFunc) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	return d(ctx, network, address)
}

// CollectionOf is the collection of a key, and false for a key that names none: the key is the name of the collection
// and [KeySuffix].
func (s *Store) CollectionOf(key string) (string, bool) {
	name, found := strings.CutSuffix(key, KeySuffix)

	return name, found && storename.ValidMongoCollection(s.name, name)
}
