package semaphore_test

import (
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/testhelpers/mock"
	"github.com/blackbirdworks/semaphore/testhelpers/mock/mockretriever"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

const componentExporter = "exporter"

// With one retriever and one exporter on the same configured logger, each gets a child that carries its own type and
// nothing of the other's, and the configured logger stays as it was.
func TestClient_PortLoggersCarryOnlyTheirOwnType(t *testing.T) {
	t.Parallel()

	service, logs := slogutil.NewObserver(slog.LevelDebug)
	before := service.Handler()
	source := mockretriever.NewInitializableRetriever("source")
	sink := &mock.Exporter{}

	client, err := semaphore.New(&semaphore.Config{
		Retriever:                       source,
		LeveledLogger:                   service,
		DataExporters:                   []semaphore.DataExporter{{Exporter: sink}},
		Name:                            nil,
		EvaluationContextEnrichment:     nil,
		Segments:                        nil,
		SegmentProvider:                 nil,
		PersistentFlagConfigurationFile: "",
		FileFormat:                      "",
		Environment:                     "",
		Notifiers:                       nil,
		Retrievers:                      nil,
		DataExporter: semaphore.DataExporter{
			Exporter:          nil,
			ExporterEventType: "",
			FlushInterval:     0,
			MaxEventInMemory:  0,
			MaxQueuedEvents:   0,
		},
		PollingInterval:            0,
		EventQueueSize:             0,
		ExporterCleanQueueInterval: 0,
		StartWithRetrieverError:    false,
		Offline:                    false,
		DisableNotifierOnInit:      false,
		EnablePollingJitter:        false,
	})
	require.NoError(t, err)

	_, err = client.BoolVariation("test-flag", ffcontext.NewEvaluationContext("user"), false)
	require.NoError(t, err)

	client.Close()

	exported := sink.GetReceivedLoggers()
	require.NotEmpty(t, exported)
	require.NotNil(t, source.ReceivedLogger)
	require.NotNil(t, source.ShutdownLogger)

	probes := map[string]*slog.Logger{
		"retriever init":     source.ReceivedLogger,
		"retriever shutdown": source.ShutdownLogger,
		componentExporter:    exported[0],
	}
	for name, logger := range probes {
		logger.InfoContext(t.Context(), "probe", slog.String("from", name))
	}

	service.InfoContext(t.Context(), "service")

	want := map[string]string{
		"retriever init": "retriever", "retriever shutdown": "retriever", componentExporter: componentExporter,
	}
	probed := logs.FilterMessage("probe").All()
	require.Len(t, probed, len(want))

	for _, entry := range probed {
		attrs := entry.ContextMap()
		from, _ := attrs["from"].(string)
		assert.Equal(t, want[from], attrs["component"], from)
	}

	served := logs.FilterMessage("service").All()
	require.Len(t, served, 1)
	assert.NotContains(t, served[0].ContextMap(), "component")
	assert.Same(t, before, service.Handler())
}
