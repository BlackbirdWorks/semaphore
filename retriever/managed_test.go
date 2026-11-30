package retriever_test

import (
	"context"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/retriever"
	"github.com/blackbirdworks/semaphore/testhelpers/mock/mockretriever"
)

// hinted is a plain retriever that declares its output format.
type hinted struct {
	mockretriever.SimpleRetriever
	format string
}

func (h *hinted) OutputFormat() string { return h.format }

func TestAdapt_Lifecycle(t *testing.T) {
	t.Parallel()

	logger := slog.New(slog.DiscardHandler)
	flagset := "set"

	t.Run("plain retriever does nothing and is ready", func(t *testing.T) {
		t.Parallel()

		plain := mockretriever.NewSimpleRetriever("plain")
		managed := retriever.Adapt(plain)

		require.NoError(t, managed.Init(context.Background(), logger, &flagset))
		require.NoError(t, managed.Shutdown(context.Background()))
		assert.True(t, managed.Ready())
		assert.False(t, managed.TakesFlagset())
		assert.Same(t, plain, managed.Source())
	})

	t.Run("standard retriever gets the logger", func(t *testing.T) {
		t.Parallel()

		mock := mockretriever.NewInitializableRetriever("standard")
		managed := retriever.Adapt(mock)

		require.NoError(t, managed.Init(context.Background(), logger, &flagset))
		require.NoError(t, managed.Shutdown(context.Background()))
		assert.Same(t, logger, mock.ReceivedLogger)
		assert.True(t, mock.InitCalled)
		assert.True(t, mock.ShutdownCalled)
		assert.True(t, managed.Ready())
		assert.False(t, managed.TakesFlagset())
	})

	t.Run("flagset retriever gets the logger and the flagset", func(t *testing.T) {
		t.Parallel()

		mock := mockretriever.NewInitializableRetrieverWithFlagset("flagset")
		managed := retriever.Adapt(mock)

		require.NoError(t, managed.Init(context.Background(), logger, &flagset))
		assert.Same(t, logger, mock.ReceivedLogger)
		assert.Same(t, &flagset, mock.ReceivedFlagset)
		assert.True(t, managed.TakesFlagset())
	})

	t.Run("legacy retriever is initialised", func(t *testing.T) {
		t.Parallel()

		mock := mockretriever.NewInitializableRetrieverLegacy("legacy")
		managed := retriever.Adapt(mock)

		require.NoError(t, managed.Init(context.Background(), logger, &flagset))
		assert.True(t, mock.InitCalled)
		assert.False(t, managed.TakesFlagset())
	})

	t.Run("failing retriever reports the error and is not ready", func(t *testing.T) {
		t.Parallel()

		mock := mockretriever.NewInitializableRetriever("failing")
		mock.InitShouldFail = true
		managed := retriever.Adapt(mock)

		require.Error(t, managed.Init(context.Background(), logger, &flagset))
		assert.False(t, managed.Ready())
	})
}

func TestAdapt_OutputFormat(t *testing.T) {
	t.Parallel()

	tests := []struct {
		source   retriever.Retriever
		name     string
		fallback string
		want     string
	}{
		{name: "no hint", source: mockretriever.NewSimpleRetriever("x"), fallback: "yaml", want: "yaml"},
		{name: "hint wins", source: &hinted{format: "json"}, fallback: "yaml", want: "json"},
		{name: "empty hint falls back", source: &hinted{}, fallback: "toml", want: "toml"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, retriever.Adapt(tt.source).OutputFormat(tt.fallback))
		})
	}
}
