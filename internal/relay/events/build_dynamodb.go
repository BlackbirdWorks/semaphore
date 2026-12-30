package events

import (
	"cmp"
	"context"
	"fmt"
	"io"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"

	"github.com/blackbirdworks/semaphore/exporter/dynamodbexporter"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/pkgs/cloudtimeout"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/dynamodbrollup"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/dynamodbstore"
)

// rollUpByDefault is whether a dynamodb usage exporter rolls up closed buckets when the entry does not say (rollUp).
const rollUpByDefault = true

// dynamoExporter builds the exporter of the usage records of a dynamodb connection. The client is the one of the
// connection factory (the same for every user of the connection, with the tracing of the SDK: one client span for each
// call, under the root span of the flush, with no table name, key or item in it): building it makes no call, so a
// DynamoDB that is down when the relay starts or reloads does not stop it, and the flush retries. The factory owns the
// client; the exporter closes only by writing the counts it still holds (Close, after the manager stopped). The
// credentials are resolved by the factory when it built the
// configuration of the connection, and the build count of that configuration is part of the identity, so a rotated
// credential or a changed endpoint rebuilds the exporter. The exporter writes a table that the operator makes; the
// entry reads that table back through the same client (the reads carry the tracing of the client too), each read
// bound by the request timeout of the connection or, with none, the default of the writer.
func (b Builder) dynamoExporter(
	ctx context.Context, id *identity, exp *bootstrap.Exporter, conns map[string]bootstrap.Connection,
) (builtExporter, error) {
	err := requireUsageEvents(exp, "a dynamodb exporter")
	if err != nil {
		return builtExporter{}, err
	}

	conn, err := connectionOf(conns, exp.Connection, bootstrap.TypeDynamoDB)
	if err != nil {
		return builtExporter{}, err
	}

	ret, err := usageRetentions(exp)
	if err != nil {
		return builtExporter{}, err
	}

	table := cmp.Or(exp.TableName, dynamodbexporter.DefaultTable)

	err = dynamodbexporter.CheckTable(table)
	if err != nil {
		return builtExporter{}, settingsError("tableName", err.Error())
	}

	if b.Factory == nil {
		return builtExporter{}, fmt.Errorf("%w: no connection factory", ErrConnectionClient)
	}

	client, err := b.Factory.DynamoDB(ctx, exp.Connection)
	if err != nil {
		return builtExporter{}, fmt.Errorf("%w: %q: %w", ErrConnectionClient, exp.Connection, err)
	}

	// after the factory built the configuration: its build count is part of the identity
	err = b.connectionIdentity(id, exp.Connection, conn)
	if err != nil {
		return builtExporter{}, err
	}

	timeout := awsRequestTimeout(conn.Cloud.DynamoDB().Timeouts)

	written := &dynamodbexporter.Exporter{
		Client:            client,
		Table:             table,
		Timeout:           timeout,
		HourlyRetention:   ret.hourly,
		DailyRetention:    ret.daily,
		LastUsedRetention: ret.lastUsed,
		Now:               b.Now,
		Tracing:           b.tracing(),
	}

	if rollUpOn(exp) {
		// the roll-up has no bound on a whole fold (it is a few hundred calls, so nothing cuts a big fold short); each
		// call to AWS has the request timeout of the connection as its own deadline
		written.Roller, err = dynamodbrollup.New(
			client, dynamodbrollup.WithTable(table), dynamodbrollup.WithNow(b.Now),
			dynamodbrollup.WithRequestTimeout(cmp.Or(timeout, cloudtimeout.Default)),
		)
		if err != nil {
			return builtExporter{}, fmt.Errorf("usage roll-up: %w", err)
		}
	}

	check := dynamoCheck(client, table)
	check.Connection, check.Kind = exp.Connection, conn.Type()

	return builtExporter{
		Exporter: written,
		closer:   written,
		check:    check,
		usage: ret.source(
			openDynamoStore(client, table, b.Now, cmp.Or(timeout, cloudtimeout.Default)),
			b.Now, b.tracing(),
		),
	}, nil
}

func rollUpOn(exp *bootstrap.Exporter) bool {
	if exp.RollUp == nil {
		return rollUpByDefault
	}

	return *exp.RollUp
}

// openDynamoStore opens the reader store of a dynamodb exporter on the client of the connection. The client belongs to
// the connection factory, so the reader has nothing to close and opening makes no call: a DynamoDB that is down does
// not fail the open, only the reads, each of which is bound by readTimeout.
func openDynamoStore(
	client *dynamodb.Client, table string, now func() time.Time, readTimeout time.Duration,
) openUsageStore {
	return func(context.Context) (usage.Store, io.Closer, error) {
		reader, err := dynamodbstore.New(
			client,
			dynamodbstore.WithTable(table),
			dynamodbstore.WithNow(now),
			dynamodbstore.WithReadTimeout(readTimeout),
		)
		if err != nil {
			return nil, nil, fmt.Errorf("usage store: %w", err)
		}

		return reader, closeFunc(func() error { return nil }), nil
	}
}

// awsRequestTimeout is the request timeout of an AWS connection, which bounds the calls of one flush; zero when the
// connection sets none, so that the exporter uses its default.
func awsRequestTimeout(t *bootstrap.Timeouts) time.Duration {
	if t == nil || t.Request == nil {
		return 0
	}

	return time.Duration(*t.Request)
}
