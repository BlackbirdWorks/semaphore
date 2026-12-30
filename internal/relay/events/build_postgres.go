package events

import (
	"cmp"
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/blackbirdworks/semaphore/exporter/postgresexporter"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/storebuild"
	"github.com/blackbirdworks/semaphore/pkgs/cloudtimeout"
)

// postgresExporter builds the exporter of the usage records of a postgresql connection. The pool is made at the first
// flush, not here: a database that is down when the relay starts or reloads does not stop it, and the flush retries.
// The pool is the one of the connection (storebuild.PostgreSQLPool), with its tracing: the statements are client spans
// under the root span of the flush, and no statement text, parameter or table name is recorded. The entry reads what
// the exporter writes: its usage source opens a pool of its own on the same connection when the first read comes, as
// the redis and valkey entries open a client of their own, and closes it when the reader leaves. The exporter closes
// the pool it made; neither pool is shared, so neither close can cut off the other.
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

	// the URI is kept for the reload's secret comparison: a rotated secret rebuilds the exporter. The pool is made
	// from this same value, not from a second read, so the comparison is about the database it writes to.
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

	// the context only bounds the start of the pool, which opens a connection only for a minConns above zero; the uri is
	// the value that the reload compares, read once at build time, for the writer and the reader alike
	newPool := func() (*pgxpool.Pool, error) {
		pool, dialErr := storebuild.PostgreSQLPool(startCtx, pgConn, uri, secrets, providers)
		if dialErr != nil {
			return nil, fmt.Errorf("postgresql: %w", dialErr)
		}

		return pool, nil
	}

	readerPool := b.PostgresReader
	if readerPool == nil {
		readerPool = func() (PostgresReaderPool, error) {
			pool, poolErr := newPool()
			if poolErr != nil {
				return nil, poolErr
			}

			return pgxPool{pool}, nil
		}
	}

	// a read waits at most as long as a write: the request timeout of the connection, or the default of the writer
	readTimeout := cmp.Or(requestTimeout(pgConn.Timeouts), cloudtimeout.Default)

	built := &postgresexporter.Exporter{
		Dial: func() (postgresexporter.Querier, error) {
			pool, dialErr := newPool()
			if dialErr != nil {
				return nil, dialErr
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

	return builtExporter{
		Exporter: built,
		closer:   built,
		check:    postgresStartCheck(uri, readerPool, exp.Connection, conn.Type()),
		usage:    ret.source(openPostgresStore(readerPool, prefix, b.Now, readTimeout), b.Now, b.tracing()),
	}, nil
}

// requestTimeout is the request timeout of the connection, which bounds the database calls of one flush; zero when
// the connection sets none, so that the exporter uses its default.
func requestTimeout(t *bootstrap.CloudTimeouts) time.Duration {
	if t == nil || t.Request == nil {
		return 0
	}

	return time.Duration(*t.Request)
}

// postgresStartCheck is the start check of the connection. A uri that does not parse names no endpoint: the check then
// fails as the flush does.
func postgresStartCheck(uri string, open func() (PostgresReaderPool, error), connection, kind string) *Check {
	var endpoint string

	parsed, err := pgxpool.ParseConfig(uri)
	if err == nil {
		endpoint = hostPort(parsed.ConnConfig.Host, parsed.ConnConfig.Port)
	}

	check := postgresCheck(endpoint, open)
	check.Connection, check.Kind = connection, kind

	return check
}
