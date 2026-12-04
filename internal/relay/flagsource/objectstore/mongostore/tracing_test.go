package mongostore_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/bson"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/mongostore"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"github.com/blackbirdworks/semaphore/testhelpers/mongofake"
)

// recorded is the spans of an in-memory tracer, and the providers that give it to a store.
func recorded() (*tracetest.InMemoryExporter, tracing.Providers, *sdktrace.TracerProvider) {
	exporter := tracetest.NewInMemoryExporter()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter))

	return exporter, tracing.New(provider, nil, nil), provider
}

// everyText is every key, value and description a span carries, as one text.
func everyText(span *tracetest.SpanStub) string {
	var out strings.Builder

	out.WriteString(span.Name + "\n" + span.Status.Description + "\n")

	for _, attr := range span.Attributes {
		out.WriteString(string(attr.Key) + "=" + attr.Value.String() + "\n")
	}

	for _, event := range span.Events {
		out.WriteString(event.Name + "\n")

		for _, attr := range event.Attributes {
			out.WriteString(string(attr.Key) + "=" + attr.Value.String() + "\n")
		}
	}

	return out.String()
}

func TestMongoStore_Tracing(t *testing.T) {
	t.Parallel()

	const (
		secretMarker = "planted-flag-content-9c1d"
		password     = "planted-password-5b2e"
	)

	tests := []struct {
		name       string
		wantStatus string
		fault      mongofake.Fault
	}{
		{name: "a command that works"},
		{name: "a command the server refuses", fault: mongofake.FaultUnauthorized, wantStatus: "command failed"},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			exporter, providers, provider := recorded()

			srv := mongofake.New(t)
			srv.Require("reader", password)
			srv.Set(database, collection, flagDoc(1, "a", bson.E{Key: "note", Value: secretMarker}))

			store := storeOn(t, plainURI(srv.Host(), "reader", password), func(cfg *mongostore.Config) {
				cfg.Tracing = providers
			})

			srv.Inject(tcase.fault)

			ctx, parent := provider.Tracer("test").Start(t.Context(), "poll")
			_, _ = read(ctx, store, keyFlags, "")

			parent.End()

			found := spansNamed(exporter, "flags.find")

			require.Len(t, found, 1, "one client span for the find")

			span := found[0]
			assert.Equal(t, trace.SpanKindClient, span.SpanKind)
			assert.Equal(t, parent.SpanContext().SpanID(), span.Parent.SpanID(), "the span is a child of the caller")
			assert.Equal(t, tcase.wantStatus, span.Status.Description)

			attrs := map[string]string{}
			for _, attr := range span.Attributes {
				attrs[string(attr.Key)] = attr.Value.String()
			}

			assert.Equal(t, "flags", attrs["db.namespace"])
			assert.Equal(t, "find", attrs["db.operation.name"])
			assert.Equal(t, "flags", attrs["db.collection.name"])

			for _, key := range []string{"db.query.text", "db.statement"} {
				assert.NotContains(t, attrs, key, "the command is not recorded")
			}

			assertNoSpanText(t, exporter, secretMarker, password, "not authorized", "filter", "mongodb://", "reader")
		})
	}
}

func TestMongoStore_Tracing_Off(t *testing.T) {
	t.Parallel()

	exporter, _, _ := recorded()
	srv, store := fakeStore(t, nil)
	srv.Set(database, collection, flagDoc(1, "a"))

	_, err := read(t.Context(), store, keyFlags, "")
	require.NoError(t, err)
	assert.Empty(t, exporter.GetSpans(), "a store without providers records nothing")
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

// spansOf are the spans the exporter has seen, as pointers: a span stub is large.
func spansOf(exporter *tracetest.InMemoryExporter) []*tracetest.SpanStub {
	stubs := exporter.GetSpans()
	out := make([]*tracetest.SpanStub, 0, len(stubs))

	for i := range stubs {
		out = append(out, &stubs[i])
	}

	return out
}
