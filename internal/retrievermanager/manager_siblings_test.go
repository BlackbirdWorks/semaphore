package retrievermanager_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"runtime/pprof"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/cache"
	"github.com/blackbirdworks/semaphore/internal/notification"
	"github.com/blackbirdworks/semaphore/internal/retrievermanager"
	"github.com/blackbirdworks/semaphore/notifier"
	"github.com/blackbirdworks/semaphore/retriever"
)

func newManager(retrievers ...retriever.Retriever) (*retrievermanager.Manager, *cache.Manager) {
	logger := slog.New(slog.DiscardHandler)
	cacheManager := cache.New(notification.NewDispatcher([]notifier.Notifier{}), "", logger)

	manager := retrievermanager.NewManager(retrievermanager.ManagerConfig{
		Name:                            nil,
		Ticker:                          nil,
		FileFormat:                      "",
		PersistentFlagConfigurationFile: "",
		PollingInterval:                 0,
		DisableNotifierOnInit:           false,
		StartWithRetrieverError:         false,
		EnablePollingJitter:             false,
	}, retrievers, cacheManager, logger)

	return manager, cacheManager
}

// untilCancelled returns when its context ends, and says so.
type untilCancelled struct {
	finished *atomic.Bool
}

func (r untilCancelled) Retrieve(ctx context.Context) ([]byte, error) {
	<-ctx.Done()
	r.finished.Store(true)

	return nil, fmt.Errorf("cancelled: %w", ctx.Err())
}

// After one retriever fails, the others get a cancelled context and are joined before the call returns.
func TestManager_ForceRefresh_ErrorCancelsAndJoinsSiblings(t *testing.T) {
	t.Parallel()

	const siblings = 3

	finished := make([]*atomic.Bool, siblings)
	retrievers := make([]retriever.Retriever, 0, 1+siblings)
	retrievers = append(retrievers, failingRetriever{})

	for i := range finished {
		finished[i] = &atomic.Bool{}
		retrievers = append(retrievers, untilCancelled{finished: finished[i]})
	}

	manager, _ := newManager(retrievers...)

	var refreshed bool

	label := t.Name()

	pprof.Do(t.Context(), pprof.Labels("siblings", label), func(ctx context.Context) {
		refreshed = manager.ForceRefresh(ctx)
	})

	assert.False(t, refreshed)

	for i, done := range finished {
		assert.True(t, done.Load(), "sibling %d was cancelled and joined before the call returned", i)
	}

	assert.Zero(t, goroutinesLabeled("siblings", label), "no goroutine of the call is left")
}

// gatedBody answers its body once its gate is closed.
type gatedBody struct {
	gate chan struct{}
	body string
}

func (r gatedBody) Retrieve(context.Context) ([]byte, error) {
	<-r.gate

	return []byte(r.body), nil
}

// The merge of several retrievers does not depend on the order in which they finish: the flags of a later retriever in
// the list replace the ones of an earlier retriever.
func TestManager_ForceRefresh_MergeOrderIsTheOrderOfTheList(t *testing.T) {
	t.Parallel()

	rng := rand.New(rand.NewPCG(609, 2))

	for seed := range 500 {
		gates := make([]chan struct{}, 3)
		retrievers := make([]retriever.Retriever, 3)

		for i := range gates {
			gates[i] = make(chan struct{})
			// every retriever has the flag "shared" with its own variation, and one flag of its own
			retrievers[i] = gatedBody{gate: gates[i], body: fmt.Sprintf(
				`{"shared":{"variations":{"from%[1]d":true,"off":false},"defaultRule":{"variation":"off"}},`+
					`"own%[1]d":{"variations":{"on":true,"off":false},"defaultRule":{"variation":"off"}}}`, i)}
		}

		manager, cacheManager := newManager(retrievers...)

		var wg sync.WaitGroup

		wg.Go(func() { require.True(t, manager.ForceRefresh(t.Context())) })

		for _, i := range rng.Perm(len(gates)) {
			close(gates[i])
		}

		wg.Wait()

		flags, err := cacheManager.AllFlags()
		require.NoError(t, err, "seed %d", seed)
		assert.Len(t, flags, 4, "seed %d", seed)

		shared, err := cacheManager.GetFlag("shared")
		require.NoError(t, err)
		assert.Contains(t, *shared.Variations, "from2", "seed %d: the last retriever of the list wins", seed)
	}
}

var errNotYet = errors.New("not yet")

// failsInit cannot be initialised: it stays in the list of retrievers that the manager initialises again.
type failsInit struct{}

func (failsInit) Retrieve(context.Context) ([]byte, error) { return []byte(singleFlagBody), nil }
func (failsInit) Init(context.Context, *string) error      { return errNotYet }
func (failsInit) Shutdown(context.Context) error           { return nil }
func (failsInit) Status() retriever.Status                 { return retriever.RetrieverNotReady }

// Refreshes that run at the same time read and write the list of retrievers that failed to initialise: under -race this
// fails without a lock.
func TestManager_ConcurrentRefreshWithFailedInit(t *testing.T) {
	t.Parallel()

	manager, _ := newManager(failsInit{}, newCountingRetriever())

	// the first initialisation fails: the retriever is on the list that each refresh initialises again
	require.Error(t, manager.Init(t.Context()))

	var wg sync.WaitGroup

	for range 8 {
		wg.Go(func() {
			for range 20 {
				_ = manager.ForceRefresh(t.Context())
			}
		})
	}

	wg.Wait()
}
