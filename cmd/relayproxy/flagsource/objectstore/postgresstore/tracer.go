package postgresstore

import (
	"context"
	"errors"

	"github.com/exaring/otelpgx"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric/noop"

	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

// errCommandFailed replaces the error of a failed query or connection in its span: the message of the driver names the
// host and the user, and the message of the server can quote the statement.
var errCommandFailed = errors.New("command failed")

// tracer is the stock OpenTelemetry tracer of the driver (otelpgx) with the statement, the parameters and the
// connection details left out of the spans (the wrapper has no acquire tracing, so the pool makes no span of its
// own), and with the message of a failure dropped: of the error only the SQLSTATE
// is kept. The span carries the server address and port and the database, which the store adds itself.
type tracer struct {
	inner *otelpgx.Tracer
}

func newTracer(providers tracing.Providers, connCfg *pgx.ConnConfig) tracer {
	meter := providers.MeterProvider
	if meter == nil {
		meter = noop.NewMeterProvider()
	}

	return tracer{inner: otelpgx.NewTracer(
		otelpgx.WithTracerProvider(providers.TracerProvider),
		otelpgx.WithMeterProvider(meter),
		otelpgx.WithDisableSQLStatementInAttributes(),
		otelpgx.WithDisableConnectionDetailsInAttributes(),
		otelpgx.WithTracerAttributes(
			attribute.String("server.address", connCfg.Host), attribute.Int("server.port", int(connCfg.Port)),
			attribute.String("db.namespace", connCfg.Database),
		),
	)}
}

// hidden is the error of a span: the SQLSTATE of a server error, and a fixed text for every other failure. A context
// that ended is its own fixed error.
func hidden(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, context.Canceled):
		return context.Canceled
	case errors.Is(err, context.DeadlineExceeded):
		return context.DeadlineExceeded
	}

	if pgErr, isServer := errors.AsType[*pgconn.PgError](err); isServer {
		return &pgconn.PgError{Severity: "ERROR", Code: pgErr.Code, Message: errCommandFailed.Error()}
	}

	return errCommandFailed
}

// TraceQueryStart implements [pgx.QueryTracer].
func (t tracer) TraceQueryStart(ctx context.Context, conn *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	return t.inner.TraceQueryStart(ctx, conn, data)
}

// TraceQueryEnd implements [pgx.QueryTracer].
func (t tracer) TraceQueryEnd(ctx context.Context, conn *pgx.Conn, data pgx.TraceQueryEndData) {
	data.Err = hidden(data.Err)
	t.inner.TraceQueryEnd(ctx, conn, data)
}

// TraceConnectStart implements [pgx.ConnectTracer].
func (t tracer) TraceConnectStart(ctx context.Context, data pgx.TraceConnectStartData) context.Context {
	return t.inner.TraceConnectStart(ctx, data)
}

// TraceConnectEnd implements [pgx.ConnectTracer].
func (t tracer) TraceConnectEnd(ctx context.Context, data pgx.TraceConnectEndData) {
	data.Err = hidden(data.Err)
	t.inner.TraceConnectEnd(ctx, data)
}
