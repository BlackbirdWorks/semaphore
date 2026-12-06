//go:build docker

package events_test

import (
	"context"
	"fmt"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/internal/connection"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

const (
	pgReadImage  = "postgres:19-alpine"
	pgReadBound  = 90 * time.Second
	pgReadDrain  = 10 * time.Second
	pgReadTable  = "readusage"
	pgReadPass   = "read-planted-secret"
	pgReadKey    = "distinctkey-7"
	pgReadApp    = "usage-reader-pool"
	pgReadTick   = 50 * time.Millisecond
	pgReadAdmin  = "usage-reader-admin"
	pgReadSchema = `
CREATE TABLE ` + pgReadTable + `_buckets (
  flag_set text COLLATE "C" NOT NULL, res smallint NOT NULL, bucket_start timestamptz NOT NULL,
  flag text COLLATE "C" NOT NULL, n bigint NOT NULL, expires_at timestamptz NOT NULL,
  PRIMARY KEY (flag_set, res, bucket_start, flag));
CREATE TABLE ` + pgReadTable + `_last (
  flag_set text COLLATE "C" NOT NULL, flag text COLLATE "C" NOT NULL, last_used bigint NOT NULL,
  expires_at timestamptz, PRIMARY KEY (flag_set, flag));`
)

// pgReadAppOf is the application name of the sessions of a test: the name of the test is part of it, so that tests
// that run in parallel never count each other's sessions.
func pgReadAppOf(t *testing.T) string {
	t.Helper()

	return pgReadApp + "-" + strings.Map(func(r rune) rune {
		if r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' {
			return r
		}

		return '-'
	}, t.Name())
}

// connectionsOf counts the server sessions of an application name, asking on the admin pool.
func connectionsOf(ctx context.Context, admin *pgxpool.Pool, app string) (int, error) {
	var count int

	err := admin.QueryRow(ctx, "SELECT count(*) FROM pg_stat_activity WHERE application_name = $1", app).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("count sessions: %w", err)
	}

	return count, nil
}

// The reader pool of a postgresql usage source holds server sessions while the reader is open and none after its
// closer ran; a read through it is a client span under the span of the request, and no span holds a table name, the
// password or the text of a statement.
func TestUsageSource_PostgresReaderPool(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(t.Context(), pgReadBound)
	defer cancel()

	ctr, err := postgres.Run(ctx, pgReadImage, postgres.WithDatabase("usage"), postgres.WithUsername("root"),
		postgres.WithPassword(pgReadPass), postgres.BasicWaitStrategies())
	testcontainers.CleanupContainer(t, ctr)
	require.NoError(t, err, "the container did not start within %s", pgReadBound)

	host, err := ctr.PortEndpoint(ctx, "5432/tcp", "")
	require.NoError(t, err)

	app := pgReadAppOf(t)
	base := "postgres://" + url.UserPassword("root", pgReadPass).String() + "@" + host + "/usage?sslmode=disable"

	admin, err := pgxpool.New(ctx, base+"&application_name="+pgReadAdmin)
	require.NoError(t, err)
	t.Cleanup(admin.Close)

	_, err = admin.Exec(ctx, pgReadSchema)
	require.NoError(t, err)

	sink := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sink))

	t.Cleanup(func() { assert.NoError(t, provider.Shutdown(context.WithoutCancel(t.Context()))) })

	cfg, opts := parseDoc(
		t,
		postgresConnections+"exporters:\n  e: {kind: postgresql, connection: db, eventType: usage, "+
			"tableName: "+pgReadTable+"}\n",
		map[string]string{envPGURI: base + "&application_name=" + app},
	)

	fac := connection.New(connection.WithTracing(tracing.New(provider, nil, nil)))

	built, err := events.Builder{Secrets: opts, Factory: fac}.Exporters(ctx, events.SpecsFrom(cfg))
	require.NoError(t, err)
	require.Len(t, built, 1)
	require.NotNil(t, built[0].Usage)

	t.Cleanup(func() { assert.NoError(t, built[0].Closer.Close()) })

	reader, closer, err := built[0].Usage.Open(ctx)
	require.NoError(t, err)
	require.NotNil(t, closer)

	requestCtx, request := provider.Tracer("test").Start(ctx, "request", trace.WithSpanKind(trace.SpanKindServer))

	_, err = reader.LastUsed(requestCtx, "s", []string{pgReadKey})
	require.NoError(t, err)

	request.End()

	open, err := connectionsOf(ctx, admin, app)
	require.NoError(t, err)
	assert.Positive(t, open, "the open reader holds sessions")

	require.NoError(t, closer.Close())

	// the server notices the closed sockets a moment later: ask until none is left, bounded by the context. A failed
	// query is "not yet", and is part of the message when the wait fails, so it never reads as zero sessions.
	drain, stop := context.WithTimeout(t.Context(), pgReadDrain)
	defer stop()

	var (
		lastCount atomic.Int64
		lastErr   atomic.Pointer[error]
	)

	lastCount.Store(int64(open))

	gone := assert.Eventually(t, func() bool {
		counted, countErr := connectionsOf(drain, admin, app)
		if countErr != nil {
			lastErr.Store(&countErr)

			return false
		}

		lastErr.Store(nil)
		lastCount.Store(int64(counted))

		return counted == 0
	}, pgReadDrain, pgReadTick, "the closer ended every session of the reader pool")
	if !gone {
		if failed := lastErr.Load(); failed != nil {
			assert.Fail(t, "the last count of sessions failed", "%v", *failed)
		}

		assert.Zero(t, lastCount.Load(), "sessions left after the closer ran")
	}

	assertReadSpans(t, sink.Ended(), request.SpanContext())
}

// assertReadSpans checks that the statements of the request are client spans under its span and that no span of the
// recording holds a table name, the password or the text of a statement.
func assertReadSpans(t *testing.T, spans []sdktrace.ReadOnlySpan, request trace.SpanContext) {
	t.Helper()

	reads := 0

	for _, span := range spans {
		if span.SpanKind() == trace.SpanKindClient && span.SpanContext().TraceID() == request.TraceID() {
			reads++

			assert.Equal(t, request.SpanID(), span.Parent().SpanID(), "a read statement is a child of the request")
		}

		assert.NotContains(t, strings.ToLower(span.Name()), pgReadTable, "no table name in a span name")
		assert.NotContains(t, strings.ToUpper(span.Name()), " FROM ", "no statement text in a span name")

		for _, attr := range span.Attributes() {
			assert.NotContains(t, []string{"db.query.text", "db.statement"}, string(attr.Key), "no statement key")

			value := attr.Value.String()
			assert.NotContains(t, value, pgReadTable, "attribute %s", attr.Key)
			assert.NotContains(t, value, pgReadPass, "attribute %s", attr.Key)
			assert.NotContains(t, strings.ToUpper(value), " FROM ", "attribute %s", attr.Key)
			assert.NotContains(t, value, pgReadKey, "attribute %s", attr.Key)
		}
	}

	assert.Positive(t, reads, "the read made at least one client span")
}
