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
	"github.com/blackbirdworks/semaphore/retriever"
)

// lifecycleRetriever counts its Init and Shutdown calls, and fails where it is told to.
type lifecycleRetriever struct {
	inits     atomic.Int32
	shutdowns atomic.Int32
	failInit  bool
	failRead  bool
}

func (r *lifecycleRetriever) Retrieve(context.Context) ([]byte, error) {
	if r.failRead {
		return nil, errInitFailed
	}

	return []byte("f:\n  variations: {A: true, B: false}\n  defaultRule: {variation: A}\n"), nil
}

func (*lifecycleRetriever) OutputFormat() string { return "yaml" }

func (r *lifecycleRetriever) Init(context.Context, *string) error {
	r.inits.Add(1)

	if r.failInit {
		return errInitFailed
	}

	return nil
}

func (r *lifecycleRetriever) Shutdown(context.Context) error {
	r.shutdowns.Add(1)

	return nil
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

			client, err := semaphore.New(&semaphore.Config{Retrievers: []retriever.Retriever{first, second}})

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

type countNotifier struct{}

func (countNotifier) Notify(context.Context, notifier.DiffCache) error { return nil }

// The notifiers of the caller are not changed: the slice keeps its elements, whatever its spare capacity.
func TestNew_LeavesTheNotifiersOfTheCaller(t *testing.T) {
	t.Parallel()

	notifiers := make([]notifier.Notifier, 1, 4)
	notifiers[0] = countNotifier{}

	client, err := semaphore.New(&semaphore.Config{
		Retriever: &lifecycleRetriever{},
		Notifiers: notifiers,
	})
	require.NoError(t, err)

	defer client.Close()

	assert.Nil(t, notifiers[:2][1], "the spare capacity of the caller is not written")
}

// The offline flag of a configuration is safe to use from several goroutines, even before Initialize ran.
func TestConfigOfflineIsRaceFree(t *testing.T) {
	t.Parallel()

	var (
		cfg semaphore.Config
		wg  sync.WaitGroup
	)

	for i := range 8 {
		wg.Go(func() {
			if i%2 == 0 {
				cfg.SetOffline(i%4 == 0)

				return
			}

			_ = cfg.IsOffline()
		})
	}

	wg.Wait()
}
