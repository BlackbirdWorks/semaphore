package events_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"

	"github.com/blackbirdworks/semaphore/exporter/kafkaexporter"
	"github.com/blackbirdworks/semaphore/internal/connection"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

// The Kafka exporter gets the providers of the connection factory: producer spans only with tracing on.
func TestBuilder_KafkaExporter_Tracing(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		traced      bool
		wantEnabled bool
	}{
		{name: "tracing on gives the providers to the exporter", traced: true, wantEnabled: true},
		{name: "tracing off gives none", traced: false, wantEnabled: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			providers := tracing.Providers{}
			if tt.traced {
				providers = tracing.New(sdktrace.NewTracerProvider(), nil, nil)
			}

			cfg, opts := parseDoc(t, "version: 2\n"+kafkaBase, nil)
			built, err := events.Builder{Secrets: opts, Factory: connection.New(connection.WithTracing(providers))}.
				Exporters(t.Context(), events.SpecsFrom(cfg))
			require.NoError(t, err)
			require.Len(t, built, 1)

			exp := inner[*kafkaexporter.Exporter](t, &built[0])
			assert.Equal(t, tt.wantEnabled, exp.Settings.Tracing.Enabled())
		})
	}
}
