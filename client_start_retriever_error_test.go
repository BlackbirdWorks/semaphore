package semaphore_test

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore"
	"github.com/blackbirdworks/semaphore/retriever"
)

var errInitFailed = errors.New("the retriever cannot start")

// failingInitRetriever is a retriever whose Init always fails.
type failingInitRetriever struct{}

func (failingInitRetriever) Retrieve(context.Context) ([]byte, error) { return nil, errInitFailed }

func (failingInitRetriever) OutputFormat() string { return "yaml" }

func (failingInitRetriever) Init(context.Context, *string) error { return errInitFailed }

func (failingInitRetriever) Shutdown(context.Context) error { return nil }

func (failingInitRetriever) Status() retriever.Status { return retriever.RetrieverNotReady }

// StartWithRetrieverError starts the client when a retriever fails to initialize, as it does when a retriever fails
// to read; without it, the error is returned.
func TestNew_StartWithRetrieverErrorOnInitError(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		start   bool
		wantErr bool
	}{
		{name: "start with the error", start: true, wantErr: false},
		{name: "refuse", start: false, wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			client, err := semaphore.New(&semaphore.Config{
				Retriever:                       failingInitRetriever{},
				StartWithRetrieverError:         tt.start,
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
				Offline:                    false,
				DisableNotifierOnInit:      false,
				EnablePollingJitter:        false,
			})

			if tt.wantErr {
				require.ErrorContains(t, err, "error while initializing the retrievers")

				return
			}

			require.NoError(t, err)
			client.Close()
			assert.NotNil(t, client)
		})
	}
}
