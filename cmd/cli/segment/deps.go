package segment

import (
	"context"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/internal/connection"
	"github.com/blackbirdworks/semaphore/internal/errlog"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/redisdial"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/valkeydial"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/redisadmin"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/valkeyadmin"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/adapters/redisstore"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/adapters/valkeystore"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

// writeTimeout is the write timeout of the valkey-go connection: a batch is bigger than a lookup.
const writeTimeout = 30 * time.Second

// Backend is a connected store, seen two ways: the commands of the admin port (the atomic swap import, the lock and
// fingerprint keys, stat) and the port of the segment writer SDK (the diff, add, remove, bump and the metadata). Both
// act on the one client, which Admin closes. A store that has no admin port in the shape of Redis commands (DynamoDB)
// sets Plain in place of Admin: every command then goes through the writer.
type Backend struct {
	// Admin is the admin port. Closing it closes the client. Nil when Plain is set.
	Admin segmentadmin.Store
	// Plain is the connection of a store without an admin port. Nil when Admin is set.
	Plain Plain
	// Segments is the port of the segment writer SDK. It never closes the client.
	Segments store.Store
}

// Plain is what the commands need of a store that has no admin port, besides the writer: the connection check and the
// fingerprint of the source that a sync keeps next to the members. Each call names the segment.
type Plain interface {
	// Ping checks the connection.
	Ping(ctx context.Context) error
	// Close releases the client, when the connection owns one.
	Close()
	// Fingerprint reads the stamp stored for the segment; ok is false when there is none.
	Fingerprint(ctx context.Context, segment string) (stamp string, ok bool, err error)
	// SetFingerprint stores the stamp of the segment.
	SetFingerprint(ctx context.Context, segment, stamp string) error
	// ForgetFingerprint removes the stamp of the segment; a missing one is not an error.
	ForgetFingerprint(ctx context.Context, segment string) error
}

// Connector connects to the store of a connection of the bootstrap file.
type Connector func(context.Context, *bootstrap.Connection, bootstrap.LoadOptions) (*Backend, error)

// Deps are the parts of the outside world that the commands use.
type Deps struct {
	// LookupEnv reads an environment variable (secrets and SEMAPHORE_* overrides).
	LookupEnv func(string) (string, bool)
	// ReadFile reads the bootstrap file, the segments document and file secrets.
	ReadFile func(string) ([]byte, error)
	// Stdin is the input of --from -.
	Stdin io.Reader
	// Open opens the input of --from.
	Open func(string) (io.ReadCloser, error)
	// Connect connects to a store.
	Connect Connector
	// NewS3 builds the client of an S3 source. Nil means the connection factory of the relay, which honours
	// ConnectionOptions.
	NewS3 func(ctx context.Context, spec *connection.S3Spec, name string) (S3Client, error)
	// ConnectionOptions are passed to the connection factory (a round tripper that counts requests, for example).
	ConnectionOptions []connection.Option
}

// DefaultDeps returns the dependencies of the real command.
func DefaultDeps() Deps {
	return Deps{
		LookupEnv: os.LookupEnv,
		ReadFile:  os.ReadFile,
		Stdin:     os.Stdin,
		Connect:   connector(),
		Open: func(name string) (io.ReadCloser, error) {
			return os.Open(name) //nolint:gosec // operator-configured path
		},
	}
}

// NewConnector is the connector of the real command, with options for the connection factory of a dynamodb connection
// (a round tripper that counts requests, for example).
func NewConnector(options ...connection.Option) Connector { return connector(options...) }

// connector connects with the client library of the type of the connection.
func connector(options ...connection.Option) Connector {
	return func(ctx context.Context, conn *bootstrap.Connection, secrets bootstrap.LoadOptions) (*Backend, error) {
		switch {
		case conn.Cloud.DynamoDB() != nil:
			return dynamoBackend(ctx, conn, secrets, options)
		case conn.Valkey != nil:
			opt, _, err := valkeydial.ClientOption(conn.Valkey, secrets)
			if err != nil {
				return nil, fmt.Errorf("valkey: %w", err)
			}

			opt.ConnWriteTimeout = max(opt.ConnWriteTimeout, writeTimeout)

			client, err := valkey.NewClient(opt)
			if err != nil {
				return nil, fmt.Errorf("valkey: %w", segmentadmin.ErrStore) // the error holds an address
			}

			seg, err := valkeystore.New(client)
			if err != nil {
				client.Close()

				return nil, fmt.Errorf("valkey: %w", err)
			}

			return &Backend{Admin: valkeyadmin.New(client), Segments: seg}, nil
		case conn.Redis != nil:
			opts, err := redisdial.Options(conn.Redis, secrets)
			if err != nil {
				return nil, fmt.Errorf("redis: %w", err)
			}

			// the writer counts what a command changed: a pipeline that the client sends again after a lost reply would
			// answer zero for a change that was made. The admin store and the writer retry the steps they know are safe.
			opts.MaxRetries = -1
			client := redis.NewUniversalClient(opts)

			seg, err := redisstore.New(client)
			if err != nil {
				errlog.Warn(context.Background(), "Close", client.Close())

				return nil, fmt.Errorf("redis: %w", err)
			}

			return &Backend{Admin: redisadmin.New(client), Segments: seg}, nil
		}

		return nil, ErrNotStore
	}
}
