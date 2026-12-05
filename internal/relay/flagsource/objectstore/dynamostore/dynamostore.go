package dynamostore

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/nilguard"
)

// OverallFactor is the number of request timeouts that the read of a whole table may take: with the default of 30
// seconds the read ends after 5 minutes, whatever the pages are.
const OverallFactor = 10

// KeySuffix ends the key of a flag set: the table is the key without it.
const KeySuffix = ".json"

// componentDynamoDB is the value of the component attribute of the lines of the store.
const componentDynamoDB = "dynamostore"

// ErrKeyRefused is the cause of a key that is no table name followed by ".json".
var ErrKeyRefused = errors.New("objectstore: the key is no table name with the .json suffix")

// Provider gives the DynamoDB client of a named connection. The connection factory (internal/connection) implements
// it. The store asks on every call, so a client the factory replaced after a reload is picked up and there is never a
// second client for the connection.
type Provider interface {
	DynamoDB(ctx context.Context, name string) (*dynamodb.Client, error)
}

// Store is an [objectstore.ObjectStore] on the tables of the DynamoDB client of a connection. A key is the name of a
// table and ".json" (flags.json reads the table flags); the store answers with one JSON document, the flag file, built
// from every item of the table. See [Store.Get] for the rules.
type Store struct {
	objectstore.NoLifecycle

	provider   Provider
	logger     *slog.Logger
	connection string
	leftOut    storekit.LeftOut
	timeout    time.Duration
}

// Option adjusts a [Store].
type Option func(*Store)

// WithRequestTimeout bounds each request of a read: one Scan call, a page, with all the attempts of the SDK and the
// waits between them. The read as a whole has a deadline of [OverallFactor] times that, and the context of the caller.
// Zero or less keeps [storekit.DefaultCloudRequestTimeout].
func WithRequestTimeout(timeout time.Duration) Option {
	return func(s *Store) {
		if timeout > 0 {
			s.timeout = timeout
		}
	}
}

var _ objectstore.ObjectStore = (*Store)(nil)

// New returns the store of the tables of the connection named connectionName. The logger receives the one line about
// items that are not flags; nil discards it.
func New(provider Provider, connectionName string, logger *slog.Logger, opts ...Option) *Store {
	store := &Store{
		provider:   provider,
		connection: connectionName,
		logger:     logctx.Component(nilguard.LoggerOrDiscard(logger), componentDynamoDB),
		timeout:    storekit.DefaultCloudRequestTimeout,
	}

	for _, opt := range opts {
		opt(store)
	}

	return store
}

// Format implements [fmt.Formatter]: every verb prints the name of the connection and nothing else.
func (s *Store) Format(f fmt.State, _ rune) {
	_, _ = f.Write([]byte("DynamoDBStore{" + s.connection + "}"))
}

// TableOf is the table of a key, and false for a key that names none: the key is the name of the table and [KeySuffix].
func TableOf(key string) (string, bool) {
	name, found := strings.CutSuffix(key, KeySuffix)

	return name, found && storekit.ValidDynamoTable(name)
}

// Get implements [objectstore.ObjectStore]. The answer is the flag file of the table.
//
//   - The ETag is the SHA-256 of that document, so an unchanged table is [objectstore.ErrNotModified]. The document
//     is rebuilt with its names in order: items that are read in another order give the same ETag.
//   - DynamoDB keeps no modification time for a table: Modified is the zero time.
//   - A table that does not exist is [objectstore.ErrNotFound]; one that exists and holds no item is the empty flag
//     set.
//   - The table is read with Scan, page after page, with consistent reads, and the read stops with
//     [objectstore.ErrTooLarge] as soon as the file would be over the limit. The pages are not one snapshot: a change
//     while they are read can tear the answer, and the next poll reads the new state.
//   - Each Scan has its own request timeout (see [WithRequestTimeout]); the read as a whole ends after [OverallFactor]
//     request timeouts, or with the context of the caller.
//   - The size of the items that are left out counts toward the limit.
//   - The items that are left out are logged when they appear and when their number changes, not at every read.
//   - The SDK retries a throttled or failed page by its own retryer, set on the connection (retry.maxAttempts); the
//     store adds no retry of its own.
func (s *Store) Get(ctx context.Context, req objectstore.GetRequest) (objectstore.Object, error) {
	table, ok := TableOf(req.Key)
	if !ok {
		return objectstore.Object{}, &objectstore.FetchError{Err: ErrKeyRefused, Reason: objectstore.ReasonDenied}
	}

	if req.VersionID != "" {
		return objectstore.Object{}, objectstore.ErrNotFound // a table keeps no versions
	}

	client, err := s.provider.DynamoDB(ctx, s.connection)
	if err != nil {
		// the connection is unknown or not DynamoDB: a configuration problem, not a transient one
		return objectstore.Object{}, &objectstore.FetchError{Err: err, Reason: objectstore.ReasonDenied}
	}

	limit := max(req.Limit, 0)

	ctx, cancel := context.WithTimeout(ctx, s.timeout*OverallFactor)
	defer cancel()

	set, err := scan(ctx, client, table, limit, s.timeout)
	if err != nil {
		return objectstore.Object{}, err
	}

	body, err := set.finish()
	if err != nil {
		return objectstore.Object{}, err
	}

	// the items that are left out are logged once when they appear or their number changes, also when the file did
	// not change
	set.report(logctx.With(ctx, s.logger), &s.leftOut, s.connection, table)

	sum := sha256.Sum256(body)
	etag := hex.EncodeToString(sum[:])

	if req.ETag == etag {
		return objectstore.Object{}, objectstore.ErrNotModified
	}

	if int64(len(body)) > limit {
		return objectstore.Object{}, objectstore.ErrTooLarge
	}

	return objectstore.Object{Bytes: body, ETag: etag}, nil
}

// scan reads every item of the table, a page at a time.
func scan(
	ctx context.Context, client *dynamodb.Client, table string, limit int64, timeout time.Duration,
) (*builder, error) {
	build := newBuilder(limit)
	input := &dynamodb.ScanInput{TableName: aws.String(table), ConsistentRead: aws.Bool(true)}

	for {
		out, err := scanPage(ctx, client, input, timeout)
		if err != nil {
			return nil, err
		}

		for _, item := range out.Items {
			err = build.add(item)
			if err != nil {
				return nil, err
			}
		}

		if len(out.LastEvaluatedKey) == 0 {
			return build, nil
		}

		input.ExclusiveStartKey = out.LastEvaluatedKey
	}
}

// scanPage sends one Scan, bounded by the request timeout. The deadline is the one of this page: the next page has its
// own.
func scanPage(
	ctx context.Context, client *dynamodb.Client, input *dynamodb.ScanInput, timeout time.Duration,
) (*dynamodb.ScanOutput, error) {
	pageCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	out, err := client.Scan(pageCtx, input)
	if err != nil {
		return nil, classify(pageCtx, err)
	}

	return out, nil
}
