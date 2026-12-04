package retrievermanager_test

import (
	"context"
	"log/slog"
	"testing"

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
			cacheManager := cache.New(notification.NewService([]notifier.Notifier{}), "", service)

			manager := retrievermanager.NewManager(
				retrievermanager.ManagerConfig{FileFormat: protocol.FormatYAML},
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
