package postgresstore_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/postgresstore"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"github.com/blackbirdworks/semaphore/testhelpers"
	"github.com/blackbirdworks/semaphore/testhelpers/cutoff"
	"github.com/blackbirdworks/semaphore/testhelpers/pgfake"
)

// spanSelect is the name of the span of the statement.
const spanSelect = "SELECT"

// recorded is the spans of an in-memory tracer, and the providers that give it to a store.
func recorded() (*tracetest.InMemoryExporter, tracing.Providers, *sdktrace.TracerProvider) {
	exporter := tracetest.NewInMemoryExporter()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter))

	return exporter, tracing.New(provider, nil, nil), provider
}

// everyText is every key, value and description a span carries, as one text.
func everyText(span *tracetest.SpanStub) string {
	var out strings.Builder

	_, _ = out.WriteString(span.Name + "\n" + span.Status.Description + "\n")

	for _, attr := range span.Attributes {
		_, _ = out.WriteString(string(attr.Key) + "=" + attr.Value.String() + "\n")
	}

	for _, event := range span.Events {
		_, _ = out.WriteString(event.Name + "\n")

		for _, attr := range event.Attributes {
			_, _ = out.WriteString(string(attr.Key) + "=" + attr.Value.String() + "\n")
		}
	}

	return out.String()
}

// spansOf are the spans the exporter has seen, as pointers: a span stub is large.
func spansOf(exporter *tracetest.InMemoryExporter) []*tracetest.SpanStub {
	stubs := exporter.GetSpans()
	out := make([]*tracetest.SpanStub, 0, len(stubs))

	for i := range stubs {
		out = append(out, &stubs[i])
	}

	return out
}

// spansNamed are the spans of the exporter with the name.
func spansNamed(exporter *tracetest.InMemoryExporter, name string) []*tracetest.SpanStub {
	var found []*tracetest.SpanStub

	for _, span := range spansOf(exporter) {
		if span.Name == name {
			found = append(found, span)
		}
	}

	return found
}

// assertNoSpanText checks that no span of the exporter holds any of the forbidden texts.
func assertNoSpanText(t *testing.T, exporter *tracetest.InMemoryExporter, forbidden ...string) {
	t.Helper()

	for _, span := range spansOf(exporter) {
		text := everyText(span)

		for _, f := range forbidden {
			assert.NotContains(t, text, f, "span %q", span.Name)
		}
	}
}

func TestPostgresStore_Tracing(t *testing.T) {
	t.Parallel()

	secretMarker := testsecret.Decode("cGxhbnRlZC1mbGFnLWNvbnRlbnQtOWMxZA==")
	password := testsecret.Decode("cGxhbnRlZC1wYXNzd29yZC01YjJl")

	tests := []struct {
		name       string
		wantStatus string
		wantState  string
		fault      pgfake.Fault
		wantSpans  int
	}{
		// the probe of the catalog and the read
		{name: "a statement that works", wantSpans: 2},
		{
			name: "a statement the server refuses", fault: pgfake.FaultPermission,
			wantStatus: "ERROR: command failed (SQLSTATE 42501)", wantState: "42501", wantSpans: 1,
		},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			exporter, providers, provider := recorded()

			srv := pgfake.New(t)
			srv.Require("reader", password)
			srv.Set("", table, pgfake.JSON(flagA, `{"note":"`+secretMarker+`"}`).InFlagset(secretMarker))

			store := storeOn(
				t,
				srv.URI("reader", password),
				func(cfg *postgresstore.Config) { cfg.Tracing = providers },
			)

			srv.Inject(tcase.fault)

			ctx, parent := provider.Tracer("test").Start(t.Context(), "poll")
			_, err := read(ctx, store, "flags/"+secretMarker+".json", "")
			testhelpers.LogError(t, err) // the flag set is a bind parameter

			parent.End()

			found := spansNamed(exporter, spanSelect)

			require.Len(t, found, tcase.wantSpans, "one client span for each statement")

			for _, span := range found {
				assert.Equal(t, trace.SpanKindClient, span.SpanKind)
				assert.Equal(
					t,
					parent.SpanContext().SpanID(),
					span.Parent.SpanID(),
					"the span is a child of the caller",
				)

				attrs := map[string]string{}
				for _, attr := range span.Attributes {
					attrs[string(attr.Key)] = attr.Value.String()
				}

				assert.Equal(t, "flags", attrs["db.namespace"])
				assert.Equal(t, "127.0.0.1", attrs["server.address"])

				for _, key := range []string{
					"db.query.text", "db.statement", "pgx.query.parameters", "user.name", "db.user",
				} {
					assert.NotContains(t, attrs, key, "the statement, its parameters and the user are not recorded")
				}
			}

			last := found[len(found)-1]
			assert.Equal(t, tcase.wantStatus, last.Status.Description)

			wantState := map[string]string{}
			for _, attr := range last.Attributes {
				wantState[string(attr.Key)] = attr.Value.String()
			}

			assert.Equal(t, tcase.wantState, wantState["pgx.sql_state"])

			assertNoSpanText(
				t,
				exporter,
				secretMarker,
				password,
				"permission denied",
				"postgres://",
				"reader",
				"flag_name",
			)
		})
	}

	t.Run("a connection has a span of its own, and spans follow the span of the poll", func(t *testing.T) {
		t.Parallel()

		exporter, providers, provider := recorded()
		srv := pgfake.New(t)
		srv.Set("", table, pgfake.JSON(flagA, "{}"))

		store := storeOn(t, srv.URI(reader, readerPW), func(cfg *postgresstore.Config) { cfg.Tracing = providers })

		ctx, parent := provider.Tracer("test").Start(t.Context(), "poll")
		_, err := read(ctx, store, keyFlags, "")

		parent.End()
		require.NoError(t, err)

		names := make([]string, 0, 4)
		for _, span := range spansOf(exporter) {
			names = append(names, span.Name)
		}

		assert.ElementsMatch(t, []string{"connect", spanSelect, spanSelect, "poll"}, names,
			"the statement of the catalog and the read")
	})
}

func TestPostgresStore_Tracing_Off(t *testing.T) {
	t.Parallel()

	exporter, _, _ := recorded()
	srv, store := fakeStore(t, nil)
	srv.Set("", table, pgfake.JSON(flagA, "{}"))

	_, err := read(t.Context(), store, keyFlags, "")
	require.NoError(t, err)
	assert.Empty(t, exporter.GetSpans(), "a store without providers records nothing")
}

// A connection that fails has a span with the fixed text of the relay: the text of the driver names the host and the
// user.
func TestPostgresStore_Tracing_ConnectionFailure(t *testing.T) {
	t.Parallel()

	exporter, providers, provider := recorded()

	srv := pgfake.New(t)
	uri := strings.Replace(srv.URI(plantedUser, plantedPassword()), srv.Host(), cutoff.Address(t), 1)

	store := storeOn(t, uri, func(cfg *postgresstore.Config) { cfg.Tracing = providers })

	ctx, parent := provider.Tracer("test").Start(t.Context(), "poll")
	_, err := read(ctx, store, keyFlags, "")

	parent.End()
	require.Error(t, err)

	var found int

	for _, span := range spansOf(exporter) {
		text := everyText(span)

		for _, forbidden := range []string{plantedPassword(), plantedUser, "failed to connect", "refused"} {
			assert.NotContains(t, text, forbidden, "span %q", span.Name)
		}

		assert.NotContains(t, text, "user=")

		if span.Name == "connect" {
			found++

			assert.Equal(t, "command failed", span.Status.Description)
			assert.Contains(t, text, "server.address=127.0.0.1", "the span names the server it tried")
		}
	}

	assert.Equal(t, 1, found)
}
