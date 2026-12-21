package retrievermanager_test

import (
	"context"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/cache"
	"github.com/blackbirdworks/semaphore/internal/notification"
	"github.com/blackbirdworks/semaphore/internal/retrievermanager"
	"github.com/blackbirdworks/semaphore/notifier"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
	"github.com/blackbirdworks/semaphore/retriever"
	"github.com/blackbirdworks/semaphore/testhelpers/mock/mockretriever"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

const (
	componentKey   = "component"
	componentValue = "retriever"
	probeMessage   = "probe"
	serviceMessage = "service"
)

// loggerRetriever is a retriever with a lifecycle that hands the logger of each Retrieve to the test.
type loggerRetriever struct {
	retrieved chan *slog.Logger
}

// heldRetriever hands the logger of each retrieval to the test, and holds every retrieval after the first (the one of
// Init) until release is closed.
type heldRetriever struct {
	retrieved chan *slog.Logger
	release   chan struct{}
	calls     atomic.Int64
}

// The retriever gets, through the context of Init and of Shutdown, a child of the service logger that carries its
// type, whatever logger the caller's context carries, and the service logger is left as it was.
func TestManager_RetrieverLoggerFromContext(t *testing.T) {
	t.Parallel()

	tests := []struct {
		callerCtx func(context.Context) context.Context
		name      string
	}{
		{name: "a bare context", callerCtx: func(ctx context.Context) context.Context { return ctx }},
		{
			name: "a context that carries another logger",
			callerCtx: func(ctx context.Context) context.Context {
				return logctx.With(ctx, slog.New(slog.DiscardHandler))
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			service, logs := slogutil.NewObserver(slog.LevelDebug)
			before := service.Handler()
			mock := mockretriever.NewInitializableRetriever(standardName)
			cacheManager := cache.New(notification.NewDispatcher([]notifier.Notifier{}), "", service)

			manager := retrievermanager.NewManager(
				retrievermanager.ManagerConfig{FileFormat: protocol.FormatYAML,
					Name:                            nil,
					Ticker:                          nil,
					PersistentFlagConfigurationFile: "",
					PollingInterval:                 0,
					DisableNotifierOnInit:           false,
					StartWithRetrieverError:         false,
					EnablePollingJitter:             false,
				},
				[]retriever.Retriever{mock}, cacheManager, service)

			ctx := tt.callerCtx(t.Context())
			require.NoError(t, manager.Init(ctx))
			require.NoError(t, manager.Shutdown(ctx))

			for name, got := range map[string]*slog.Logger{"init": mock.ReceivedLogger, "shutdown": mock.ShutdownLogger} {
				require.NotNil(t, got, name)
				assert.NotSame(t, service, got, name)

				got.InfoContext(t.Context(), probeMessage, slog.String("call", name))
			}

			service.InfoContext(t.Context(), serviceMessage)

			probed := logs.FilterMessage(probeMessage).All()
			require.Len(t, probed, 2)

			for _, entry := range probed {
				assert.Equal(t, componentValue, entry.ContextMap()[componentKey], entry.ContextMap()["call"])
			}

			served := logs.FilterMessage(serviceMessage).All()
			require.Len(t, served, 1)
			assert.NotContains(t, served[0].ContextMap(), componentKey)
			assert.Same(t, before, service.Handler())
		})
	}
}

func (*loggerRetriever) Init(context.Context, *string) error { return nil }

func (*loggerRetriever) Shutdown(context.Context) error { return nil }

func (*loggerRetriever) Status() retriever.Status { return retriever.RetrieverReady }

func (r *loggerRetriever) Retrieve(ctx context.Context) ([]byte, error) {
	r.retrieved <- logctx.From(ctx)

	return []byte(`{"flag": {"variations": {"a": true, "b": false}, "defaultRule": {"variation": "a"}}}`), nil
}

// The retrieval of a poll and the one of ForceRefresh get the child of the service logger that carries the type of
// the retriever manager, whatever the context of the caller.
func TestManager_RetrieveLoggerFromContext(t *testing.T) {
	t.Parallel()

	tests := []struct {
		act  func(t *testing.T, manager *retrievermanager.Manager, ticks chan time.Time)
		name string
	}{
		{
			name: "poll",
			act: func(t *testing.T, _ *retrievermanager.Manager, ticks chan time.Time) {
				t.Helper()

				ticks <- time.Time{}
			},
		},
		{
			name: "force refresh",
			act: func(t *testing.T, manager *retrievermanager.Manager, _ chan time.Time) {
				t.Helper()

				assert.True(t, manager.ForceRefresh(t.Context()))
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			service, logs := slogutil.NewObserver(slog.LevelDebug)
			source := &loggerRetriever{retrieved: make(chan *slog.Logger, 8)}
			ticks := make(chan time.Time, 1)
			cacheManager := cache.New(notification.NewDispatcher([]notifier.Notifier{}), "", service)

			manager := retrievermanager.NewManager(retrievermanager.ManagerConfig{
				FileFormat:                      protocol.FormatJSON,
				PollingInterval:                 time.Hour,
				Ticker:                          func(time.Duration) (<-chan time.Time, func()) { return ticks, func() {} },
				Name:                            nil,
				PersistentFlagConfigurationFile: "",
				DisableNotifierOnInit:           false,
				StartWithRetrieverError:         false,
				EnablePollingJitter:             false,
			}, []retriever.Retriever{source}, cacheManager, service)

			require.NoError(t, manager.Init(t.Context()))
			//nolint:errcheck // best-effort cleanup in test teardown
			t.Cleanup(func() { _ = manager.Shutdown(context.Background()) })

			<-source.retrieved // the retrieval of Init

			tt.act(t, manager, ticks)

			got := <-source.retrieved
			assert.NotSame(t, service, got)

			got.InfoContext(t.Context(), probeMessage)

			probed := logs.FilterMessage(probeMessage).All()
			require.Len(t, probed, 1)
			assert.Equal(t, componentValue, probed[0].ContextMap()[componentKey])
		})
	}
}

func (*heldRetriever) Init(context.Context, *string) error { return nil }

func (*heldRetriever) Shutdown(context.Context) error { return nil }

func (*heldRetriever) Status() retriever.Status { return retriever.RetrieverReady }

func (r *heldRetriever) Retrieve(ctx context.Context) ([]byte, error) {
	r.retrieved <- logctx.From(ctx)

	if r.calls.Add(1) > 1 {
		<-r.release
	}

	return []byte(`{"flag": {"variations": {"a": true, "b": false}, "defaultRule": {"variation": "a"}}}`), nil
}

// A poll that StartPolling runs on a bare context (a client that goes back online passes the context of its user) gives
// its retrievals the child of the service logger that carries the type of the retriever manager. Two polling loops
// read the ticks (the one of Init and the one started here): each takes one tick and holds its retrieval, so the
// retrieval of the loop started here is seen whichever loop takes which tick.
func TestManager_StartPollingLoggerFromContext(t *testing.T) {
	t.Parallel()

	service, logs := slogutil.NewObserver(slog.LevelDebug)
	source := &heldRetriever{retrieved: make(chan *slog.Logger, 8), release: make(chan struct{})}
	ticks := make(chan time.Time)
	cacheManager := cache.New(notification.NewDispatcher([]notifier.Notifier{}), "", service)

	manager := retrievermanager.NewManager(retrievermanager.ManagerConfig{
		FileFormat:                      protocol.FormatJSON,
		PollingInterval:                 time.Hour,
		Ticker:                          func(time.Duration) (<-chan time.Time, func()) { return ticks, func() {} },
		Name:                            nil,
		PersistentFlagConfigurationFile: "",
		DisableNotifierOnInit:           false,
		StartWithRetrieverError:         false,
		EnablePollingJitter:             false,
	}, []retriever.Retriever{source}, cacheManager, service)

	require.NoError(t, manager.Init(t.Context()))
	<-source.retrieved // the retrieval of Init

	started := make(chan struct{})

	go func() {
		defer close(started)

		manager.StartPolling(context.Background()) // no logger, no cancellation
	}()

	ticks <- time.Time{}

	first := <-source.retrieved

	ticks <- time.Time{}

	second := <-source.retrieved

	for _, got := range []*slog.Logger{first, second} {
		assert.NotSame(t, service, got)

		got.InfoContext(t.Context(), probeMessage)
	}

	probed := logs.FilterMessage(probeMessage).All()
	require.Len(t, probed, 2)

	for _, entry := range probed {
		assert.Equal(t, componentValue, entry.ContextMap()[componentKey])
	}

	close(source.release)
	require.NoError(t, manager.Shutdown(context.WithoutCancel(t.Context())))
	<-started
}
