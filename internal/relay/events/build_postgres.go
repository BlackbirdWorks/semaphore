package events

import (
	"cmp"
	"context"
	"fmt"
	"time"

	"github.com/blackbirdworks/semaphore/exporter/postgresexporter"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/storebuild"
)

// postgresExporter builds the exporter of the usage records of a postgresql connection. The pool is made at the first
// flush, not here: a database that is down when the relay starts or reloads does not stop it, and the flush retries.
// The pool is the one of the connection (storebuild.PostgreSQLPool), with its tracing: the statements are client spans
// under the root span of the flush, and no statement text, parameter or table name is recorded. The exporter has no
// reader yet, so the entry has no usage source.
func (b Builder) postgresExporter(
	ctx context.Context, id *identity, exp *bootstrap.Exporter, conns map[string]bootstrap.Connection,
) (builtExporter, error) {
	err := requireUsageEvents(exp, "a postgresql exporter")
	if err != nil {
		return builtExporter{}, err
	}

	conn, err := connectionOf(conns, exp.Connection, bootstrap.TypePostgreSQL)
	if err != nil {
		return builtExporter{}, err
	}

	// the URI is part of the identity: a rotated secret rebuilds the exporter. The pool is made from this same value,
	// not from a second read, so the identity always names the database that the exporter writes to.
	uri, err := b.secret(id, "connection.uri", conn.Cloud.PostgreSQL().URI)
	if err != nil {
		return builtExporter{}, err
	}

	err = b.connectionIdentity(id, exp.Connection, conn)
	if err != nil {
		return builtExporter{}, err
	}

	ret, err := usageRetentions(exp)
	if err != nil {
		return builtExporter{}, err
	}

	prefix := cmp.Or(exp.TableName, postgresexporter.DefaultTablePrefix)

	err = postgresexporter.CheckTablePrefix(prefix)
	if err != nil {
		return builtExporter{}, settingsError("tableName", err.Error())
	}

	// the pool starts when the first flush runs, after the build is over: only the values of the context stay
	startCtx := context.WithoutCancel(ctx)
	pgConn, secrets, providers := conn.Cloud.PostgreSQL(), b.Secrets, b.tracing()

	built := &postgresexporter.Exporter{
		Dial: func() (postgresexporter.Querier, error) {
			// the context only bounds the start of the pool, which opens a connection here only for a minConns above zero
			pool, dialErr := storebuild.PostgreSQLPool(startCtx, pgConn, uri, secrets, providers)
			if dialErr != nil {
				return nil, fmt.Errorf("postgresql: %w", dialErr)
			}

			return postgresexporter.NewQuerier(pool), nil
		},
		TablePrefix:       prefix,
		Timeout:           requestTimeout(pgConn.Timeouts),
		HourlyRetention:   ret.hourly,
		DailyRetention:    ret.daily,
		LastUsedRetention: ret.lastUsed,
		Now:               b.Now,
	}

	return builtExporter{Exporter: built, closer: built}, nil
}

// requestTimeout is the request timeout of the connection, which bounds the database calls of one flush; zero when
// the connection sets none, so that the exporter uses its default.
func requestTimeout(t *bootstrap.CloudTimeouts) time.Duration {
	if t == nil || t.Request == nil {
		return 0
	}

	return time.Duration(*t.Request)
}
