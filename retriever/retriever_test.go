package retriever_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore"
	"github.com/blackbirdworks/semaphore/retriever"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
	"github.com/blackbirdworks/semaphore/testhelpers/mock/mockretriever"
)

const (
	simpleName   = "simple"
	standardName = "standard"
)

func TestMixTypesOfRetrievers(t *testing.T) {
	t.Parallel()

	simple := mockretriever.NewSimpleRetriever(simpleName)
	initRetriever := mockretriever.NewInitializableRetriever(standardName)
	intRetrieverFlagset := mockretriever.NewInitializableRetriever(fixtures.FlagsetBare)
	goff, err := semaphore.New(&semaphore.Config{
		PollingInterval: 10 * time.Second,
		Retrievers: []retriever.Retriever{
			simple,
			initRetriever,
			intRetrieverFlagset,
		},
		Retriever:                       nil,
		LeveledLogger:                   nil,
		Name:                            nil,
		EvaluationContextEnrichment:     nil,
		Segments:                        nil,
		SegmentProvider:                 nil,
		PersistentFlagConfigurationFile: "",
		FileFormat:                      "",
		Environment:                     "",
		Notifiers:                       nil,
		DataExporters:                   nil,
		DataExporter: semaphore.DataExporter{
			Exporter:          nil,
			ExporterEventType: "",
			FlushInterval:     0,
			MaxEventInMemory:  0,
			MaxQueuedEvents:   0,
		},
		EventQueueSize:             0,
		ExporterCleanQueueInterval: 0,
		StartWithRetrieverError:    false,
		Offline:                    false,
		DisableNotifierOnInit:      false,
		EnablePollingJitter:        false,
	})
	require.NoError(t, err)
	goff.Close()

	assert.True(t, simple.RetrieveCalled)

	assert.True(t, initRetriever.InitCalled)
	assert.True(t, initRetriever.StatusCalled)
	assert.True(t, initRetriever.RetrieveCalled)
	assert.True(t, initRetriever.ShutdownCalled)

	assert.True(t, intRetrieverFlagset.InitCalled)
	assert.True(t, intRetrieverFlagset.StatusCalled)
	assert.True(t, intRetrieverFlagset.RetrieveCalled)
	assert.True(t, intRetrieverFlagset.ShutdownCalled)
}
