//go:build docker

package events_test

import (
	"context"
	"log/slog"
	"net/url"
	"strings"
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

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/internal/connection"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

const (
	pgTraceImage = "postgres:19-alpine"
	pgTraceBound = 90 * time.Second
	pgTraceTable = "tracedusage"
	pgFlushSpan  = "exporter flush"
	pgTracePass  = "traced-planted-secret"
)

const pgTraceSchema = `
CREATE TABLE ` + pgTraceTable + `_buckets (
  flag_set text COLLATE "C" NOT NULL, res smallint NOT NULL, bucket_start timestamptz NOT NULL,
  flag text COLLATE "C" NOT NULL, n bigint NOT NULL, expires_at timestamptz NOT NULL,
  PRIMARY KEY (flag_set, res, bucket_start, flag));
CREATE TABLE ` + pgTraceTable + `_last (
  flag_set text COLLATE "C" NOT NULL, flag text COLLATE "C" NOT NULL, last_used bigint NOT NULL,
  expires_at timestamptz, PRIMARY KEY (flag_set, flag));`

// The pool of the PostgreSQL exporter that the relay builds records one client span for each statement of a flush,
// under the root span of the flush, and no span holds the text of a statement, a table name or a password.
func TestBuilder_PostgresExporter_Tracing(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(t.Context(), pgTraceBound)
	defer cancel()

	ctr, err := postgres.Run(ctx, pgTraceImage, postgres.WithDatabase("usage"), postgres.WithUsername("root"),
		postgres.WithPassword(pgTracePass), postgres.BasicWaitStrategies())
	testcontainers.CleanupContainer(t, ctr)
	require.NoError(t, err, "the container did not start within %s", pgTraceBound)

	host, err := ctr.PortEndpoint(ctx, "5432/tcp", "")
	require.NoError(t, err)

	uri := "postgres://" + url.UserPassword("root", pgTracePass).String() + "@" + host + "/usage?sslmode=disable"

	admin, err := pgxpool.New(ctx, uri)
	require.NoError(t, err)
	t.Cleanup(admin.Close)

	_, err = admin.Exec(ctx, pgTraceSchema)
	require.NoError(t, err)

	sink := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sink))

	t.Cleanup(func() { assert.NoError(t, provider.Shutdown(context.WithoutCancel(t.Context()))) })

	cfg, opts := parseDoc(
		t,
		postgresConnections+"exporters:\n  e: {kind: postgresql, connection: db, eventType: usage, "+
			"tableName: "+pgTraceTable+"}\n",
		map[string]string{envPGURI: uri},
	)

	fac := connection.New(connection.WithTracing(tracing.New(provider, nil, nil)))

	built, err := events.Builder{Secrets: opts, Factory: fac}.Exporters(ctx, events.SpecsFrom(cfg))
	require.NoError(t, err)
	require.Len(t, built, 1)

	t.Cleanup(func() { assert.NoError(t, built[0].Closer.Close()) })

	used := time.Now().UTC()
	flushCtx := logctx.With(ctx, slog.New(slog.DiscardHandler))

	require.NoError(t, built[0].Config.Exporter.Export(flushCtx,
		[]exporter.ExportableEvent{exporter.NewUsageEvent("s", "f", 1, used, used, used)}))

	var root sdktrace.ReadOnlySpan

	for _, span := range sink.Ended() {
		if span.Name() == pgFlushSpan {
			root = span
		}
	}

	require.NotNil(t, root, "the flush has a root span")

	clients := 0

	for _, span := range sink.Ended() {
		if span.SpanKind() != trace.SpanKindClient {
			continue
		}

		clients++

		assert.Equal(t, root.SpanContext().SpanID(), span.Parent().SpanID(), "a statement is a child of the flush")
	}

	assert.GreaterOrEqual(t, clients, 4, "begin, two upserts and commit, at least")

	for _, span := range sink.Ended() {
		assert.NotContains(t, strings.ToLower(span.Name()), pgTraceTable, "no table name in a span name")
		assert.NotContains(t, span.Name(), "INSERT INTO", "no statement text in a span name")

		for _, kv := range span.Attributes() {
			value := kv.Value.String()
			assert.NotContains(t, value, pgTraceTable, "attribute %s", kv.Key)
			assert.NotContains(t, value, pgTracePass, "attribute %s", kv.Key)
			assert.NotContains(t, strings.ToUpper(value), "INSERT INTO", "attribute %s", kv.Key)
		}
	}
}
