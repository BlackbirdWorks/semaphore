package events_test

import (
	"context"
	"fmt"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/notifier"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
	"github.com/blackbirdworks/semaphore/testhelpers"
)

// cancelFanOutChildren is how many child contexts the notifier below hangs on the context of its call: cancelling that
// context then takes a few milliseconds, which is the window the test needs.
const cancelFanOutChildren = 50_000

// fanOutNotifier waits for the end of its context and returns at once. It hangs many child contexts on it first: the
// done channel of the context closes before the children are cancelled, so the call returns while the caller of the
// cancel is still busy with the children.
type fanOutNotifier struct {
	entered  chan struct{}
	children []context.CancelFunc
}

// Reloads and CheckTargets run on several goroutines: under -race the unguarded checks of the runtime are a data race.
func TestRuntime_ReloadAndCheckTargetsDoNotRace(t *testing.T) {
	t.Parallel()

	doc := fmt.Sprintf("exporters:\n  files: {kind: file, outputDir: %s, flushInterval: 1h}\n", t.TempDir())
	runtime := newRuntime(
		t,
		&events.RuntimeConfig{
			Builder: events.Builder{
				Secrets: bootstrap.LoadOptions{
					LookupEnv:          nil,
					ReadFile:           nil,
					AllowInlineSecrets: false,
					SkipRelayChecks:    false,
				},
			},
		},
	)

	require.NoError(t, runtime.Start(context.Background(), make(chan flagruntime.Change)))

	cfg, _ := parse(t, doc)

	var wg sync.WaitGroup

	for range 4 {
		wg.Go(func() {
			_, reloadErr := runtime.Reload(context.Background(), events.SpecsFrom(cfg))
			assert.NoError(t, reloadErr)
		})
		wg.Go(func() { _ = runtime.CheckTargets() })
	}

	wg.Wait()
}

// The window is the time between the end of the first step of the shutdown (the readers are closed) and the moment the
// dispatcher is marked closed; no code of the test runs inside it, so five goroutines race for it in a loop (it fails
// on main in 20 of 20 runs). A reload that races the shutdown either finishes before it (its readers are closed by the
// shutdown) or finds the runtime closed: no reader of a reload is left open, and the usage store names are empty after
// the shutdown.
func TestRuntime_ShutdownWinsOverConcurrentReload(t *testing.T) {
	t.Parallel()

	for range 100 {
		closer := &countCloser{}
		def := lazyDef("a", func(context.Context) (usage.Store, io.Closer, error) { return nil, closer, nil })

		runtime := events.NewRuntime(&events.RuntimeConfig{})
		require.NoError(t, runtime.Start(context.Background(), make(chan flagruntime.Change)))

		var wg sync.WaitGroup

		start := make(chan struct{})

		for range 4 {
			wg.Go(func() {
				<-start

				_, err := runtime.Apply(context.Background(), []events.ExporterDef{def}, nil)
				testhelpers.LogError(t, err)
			})
		}

		wg.Go(func() {
			<-start

			_, err := runtime.Shutdown(context.Background())
			assert.NoError(t, err)
		})

		close(start)
		wg.Wait()

		assert.Empty(t, runtime.UsageStoreNames(), "a reader of a reload that lost the race to the shutdown was left")
	}
}

func (n *fanOutNotifier) Notify(ctx context.Context, _ notifier.DiffCache) error {
	// the children are not cancelled here: that would wait for the lock that the cancel of the parent holds
	n.children = make([]context.CancelFunc, 0, cancelFanOutChildren)

	for range cancelFanOutChildren {
		_, cancel := context.WithCancel(ctx)
		n.children = append(n.children, cancel)
	}

	n.entered <- struct{}{}

	<-ctx.Done()

	return fmt.Errorf("notify: %w", ctx.Err())
}

// A drain that passes its deadline cuts the run, and when the call ends because of that cut the run is stopped: the
// state never goes back from stopped to cut. The fake call returns as soon as the context of the call is done, and
// the cancel of that context stays busy for milliseconds afterwards, so the run ends (stopped) long before a drain
// that wrote its cut after the cancel would write it.
func TestNotifications_CutRunEndsStopped(t *testing.T) {
	t.Parallel()

	held := &fanOutNotifier{entered: make(chan struct{}, 1)}

	notes, changes := startNotifications(
		t, &events.NotificationsConfig{QueueSize: 8, DrainTimeout: time.Nanosecond},
	)

	_, err := notes.Apply(context.Background(), []events.NotifierDef{ndef("n", "v1", held)})
	require.NoError(t, err)

	changes <- change("set", 1)

	await(t, held.entered, "the notifier to take the change")

	_, err = notes.Apply(context.Background(), nil)
	require.NoError(t, err)
	require.NoError(t, notes.WaitDrains(bounded(t)))

	assert.Equal(t, events.StateStopped, notes.Status().Notifiers[0].State)
}
