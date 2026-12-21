package semaphore_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore"
	"github.com/blackbirdworks/semaphore/notifier"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
	"github.com/blackbirdworks/semaphore/retriever"
)

// lifecycleRetriever counts its Init and Shutdown calls, and fails where it is told to.
type lifecycleRetriever struct {
	shutdownErr error
	inits       atomic.Int32
	shutdowns   atomic.Int32
	failInit    bool
	failRead    bool
}

type countNotifier struct{}

func (r *lifecycleRetriever) Retrieve(context.Context) ([]byte, error) {
	if r.failRead {
		return nil, errInitFailed
	}

	return []byte("f:\n  variations: {A: true, B: false}\n  defaultRule: {variation: A}\n"), nil
}

func (*lifecycleRetriever) OutputFormat() string { return protocol.FormatYAML }

func (r *lifecycleRetriever) Init(context.Context, *string) error {
	r.inits.Add(1)

	if r.failInit {
		return errInitFailed
	}

	return nil
}

func (r *lifecycleRetriever) Shutdown(context.Context) error {
	r.shutdowns.Add(1)

	return r.shutdownErr
}

func (*lifecycleRetriever) Status() retriever.Status { return retriever.RetrieverReady }

// A client that fails to start releases the retrievers it had initialized.
func TestNew_FailedStartShutsTheRetrieversDown(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		failInit bool
		failRead bool
	}{
		{name: "the second retriever fails to initialize", failInit: true},
		{name: "the second retriever fails the first read", failRead: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			first := &lifecycleRetriever{}
			second := &lifecycleRetriever{failInit: tt.failInit, failRead: tt.failRead}

			client, err := semaphore.New(
				&semaphore.Config{
					Retrievers:                      []retriever.Retriever{first, second},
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
					PollingInterval:            0,
					EventQueueSize:             0,
					ExporterCleanQueueInterval: 0,
					StartWithRetrieverError:    false,
					Offline:                    false,
					DisableNotifierOnInit:      false,
					EnablePollingJitter:        false,
				},
			)

			require.Error(t, err)
			assert.Nil(t, client)
			assert.Equal(t, int32(1), first.inits.Load())
			assert.Equal(t, int32(1), first.shutdowns.Load(), "the retriever that started is shut down")
		})
	}
}

// A nil configuration is an error, not a panic.
func TestNewWithContext_NilConfig(t *testing.T) {
	t.Parallel()

	var (
		client *semaphore.Client
		err    error
	)

	require.NotPanics(t, func() { client, err = semaphore.NewWithContext(t.Context(), nil) })
	require.Error(t, err)
	assert.Nil(t, client)
}

func (countNotifier) Notify(context.Context, notifier.DiffCache) error { return nil }

// The notifiers of the caller are not changed: the slice keeps its elements, whatever its spare capacity.
func TestNew_LeavesTheNotifiersOfTheCaller(t *testing.T) {
	t.Parallel()

	notifiers := make([]notifier.Notifier, 1, 4)
	notifiers[0] = countNotifier{}

	client, err := semaphore.New(&semaphore.Config{
		Retriever:                       &lifecycleRetriever{},
		Notifiers:                       notifiers,
		LeveledLogger:                   nil,
		Name:                            nil,
		EvaluationContextEnrichment:     nil,
		Segments:                        nil,
		SegmentProvider:                 nil,
		PersistentFlagConfigurationFile: "",
		FileFormat:                      "",
		Environment:                     "",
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
		StartWithRetrieverError:    false,
		Offline:                    false,
		DisableNotifierOnInit:      false,
		EnablePollingJitter:        false,
	})
	require.NoError(t, err)

	defer client.Close()

	assert.Nil(t, notifiers[:2][1], "the spare capacity of the caller is not written")
}

// The offline mode of a client is safe to use from several goroutines.
func TestClientOfflineIsRaceFree(t *testing.T) {
	t.Parallel()

	client, err := semaphore.New(
		&semaphore.Config{
			Retriever:                       &lifecycleRetriever{},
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
			StartWithRetrieverError:    false,
			Offline:                    false,
			DisableNotifierOnInit:      false,
			EnablePollingJitter:        false,
		},
	)
	require.NoError(t, err)

	defer client.Close()

	var wg sync.WaitGroup

	for idx := range 8 {
		wg.Go(func() {
			if idx%2 == 0 {
				client.SetOffline(idx%4 == 0)

				return
			}

			_ = client.IsOffline()
		})
	}

	wg.Wait()

	client.SetOffline(true)
	assert.True(t, client.IsOffline())
	client.SetOffline(false)
	assert.False(t, client.IsOffline())
}
