package retrievermanager_test

import (
	"context"
	"log/slog"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/cache"
	"github.com/blackbirdworks/semaphore/internal/notification"
	"github.com/blackbirdworks/semaphore/internal/retrievermanager"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
	"github.com/blackbirdworks/semaphore/retriever"
)

// panicOnSecondCall is a retriever that serves the flags, except on its second call, which panics.
type panicOnSecondCall struct{ calls atomic.Int64 }

func (r *panicOnSecondCall) Retrieve(context.Context) ([]byte, error) {
	if r.calls.Add(1) == 2 {
		panic("retrieve failed")
	}

	return []byte(twoFlags), nil
}

// TestManager_RetrieverPanic: a retriever that panics fails that refresh (the flags in the cache stay) and the
// refresh after it works: the application that embeds the client is not taken down.
func TestManager_RetrieverPanic(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	logger := slog.New(slog.DiscardHandler)
	cacheManager := cache.New(notification.NewDispatcher(nil), "", logger)

	manager := retrievermanager.NewManager(
		retrievermanager.ManagerConfig{FileFormat: protocol.FormatYAML, DisableNotifierOnInit: true,
			Name:                            nil,
			Ticker:                          nil,
			PersistentFlagConfigurationFile: "",
			PollingInterval:                 0,
			StartWithRetrieverError:         false,
			EnablePollingJitter:             false,
		},
		[]retriever.Retriever{&panicOnSecondCall{}}, cacheManager, logger)

	require.NoError(t, manager.Init(ctx))

	assert.False(t, manager.ForceRefresh(ctx), "the refresh that panicked failed")

	flags, err := cacheManager.AllFlags()
	require.NoError(t, err)
	assert.Len(t, flags, 2, "the flags of the cache stayed")

	assert.True(t, manager.ForceRefresh(ctx), "the next refresh works")
	require.NoError(t, manager.Shutdown(ctx))
}
