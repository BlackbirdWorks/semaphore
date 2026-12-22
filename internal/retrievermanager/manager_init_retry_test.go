package retrievermanager_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/retrievermanager"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
	"github.com/blackbirdworks/semaphore/retriever"
)

// lateRetriever fails its first Init, and its Retrieve while it is not initialized. Its next Inits wait for gate (nil:
// they do not wait) and succeed. It counts the Inits, and the most that ran at the same time.
type lateRetriever struct {
	gate    chan struct{}
	entered chan struct{}
	retr    chan struct{}
	overlap chan struct{}
	inits   atomic.Int32
	running atomic.Int32
	peak    atomic.Int32
	ready   atomic.Bool
}

func newLateRetriever(gate chan struct{}) *lateRetriever {
	return &lateRetriever{
		gate: gate, entered: make(chan struct{}, 64), retr: make(chan struct{}, 64),
		overlap: make(chan struct{}, 64),
	}
}

func (r *lateRetriever) Init(context.Context, *string) error {
	now := r.running.Add(1)
	defer r.running.Add(-1)

	if now > 1 {
		r.overlap <- struct{}{}
	}

	for {
		p := r.peak.Load()
		if now <= p || r.peak.CompareAndSwap(p, now) {
			break
		}
	}

	if r.inits.Add(1) == 1 {
		return errNo
	}

	r.entered <- struct{}{}

	if r.gate != nil {
		<-r.gate
	}

	r.ready.Store(true)

	return nil
}

func (r *lateRetriever) Status() retriever.Status {
	if r.ready.Load() {
		return retriever.RetrieverReady
	}

	return retriever.RetrieverNotReady
}

func (*lateRetriever) Shutdown(context.Context) error { return nil }

func (r *lateRetriever) Retrieve(context.Context) ([]byte, error) {
	select {
	case r.retr <- struct{}{}:
	default:
	}

	if !r.ready.Load() {
		return nil, errTheSourceIsDown
	}

	return []byte(singleFlagBody), nil
}

// A retriever whose Init fails does not stop the polling: the fallback loads the flags that exist, and the next poll
// initializes the retriever again.
func TestManagerInit_RetrieverInitFailure(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		startAnyway  bool
		persisted    bool
		wantFlagInit bool
	}{
		{name: "retriever error tolerated", startAnyway: true},
		{name: "persistent file", persisted: true, wantFlagInit: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			r := newLateRetriever(nil)
			ticker := newManualTicker()
			conf := retrievermanager.ManagerConfig{
				FileFormat:                      protocol.FormatYAML,
				StartWithRetrieverError:         tt.startAnyway,
				PollingInterval:                 pollingInterval,
				Ticker:                          ticker.New,
				Name:                            nil,
				PersistentFlagConfigurationFile: "",
				DisableNotifierOnInit:           false,
				EnablePollingJitter:             false,
			}

			if tt.persisted {
				conf.PersistentFlagConfigurationFile = filepath.Join(t.TempDir(), "persist.yaml")
				require.NoError(t, os.WriteFile(conf.PersistentFlagConfigurationFile, []byte(persistedFlags), 0o600))
			}

			mgr := newErrorManager(r, conf)

			require.NoError(t, mgr.Init(t.Context()))

			//nolint:errcheck // best-effort cleanup in defer
			defer func() { _ = mgr.Shutdown(context.Background()) }()

			flags, err := mgr.GetFlagsFromCache(t.Context())
			require.NoError(t, err)
			// the persistent file serves the flags until the retriever is up
			assert.Equal(t, tt.wantFlagInit, len(flags) > 0)

			// the polling runs: a tick initializes the retriever again, then reads it
			assert.Len(t, ticker.asked(), 1)

			ticker.ticks <- timeZero()

			<-r.entered
			<-r.retr

			assert.Equal(t, int32(2), r.inits.Load())
		})
	}
}

// Calls that retry the failed Init at the same time run it one after the other, and the retriever is initialized once.
// The first retry stays inside Init until the test lets it go; the test then waits until every other caller is parked
// on the lock of the retries (read from the stacks of the goroutines), or a second Init enters the retriever, which
// the retriever reports. Neither wait depends on a delay.
func TestManager_ForceRefresh_SerializesInitRetries(t *testing.T) {
	t.Parallel()

	const callers = 6

	gate := make(chan struct{})
	release := sync.OnceFunc(func() { close(gate) })
	r := newLateRetriever(gate)
	conf := retrievermanager.ManagerConfig{FileFormat: protocol.FormatJSON, StartWithRetrieverError: true,
		Name:                            nil,
		Ticker:                          nil,
		PersistentFlagConfigurationFile: "",
		PollingInterval:                 0,
		DisableNotifierOnInit:           false,
		EnablePollingJitter:             false,
	}
	mgr := newErrorManager(r, conf)

	require.NoError(t, mgr.Init(t.Context()))

	//nolint:errcheck // best-effort cleanup in defer
	defer func() { _ = mgr.Shutdown(context.Background()) }()

	var wg sync.WaitGroup

	// when the test fails, the Inits that wait on the gate are let go
	defer wg.Wait()
	defer release()

	for range callers {
		wg.Go(func() { mgr.ForceRefresh(t.Context()) })
	}

	<-r.entered

	for parkedOnRetryLock(mgr) < callers-1 {
		select {
		case <-r.overlap:
			require.FailNow(t, "a second Init entered the retriever while the first one was inside")
		default:
			runtime.Gosched()
		}
	}

	release()
	wg.Wait()

	assert.Equal(t, int32(1), r.peak.Load(), "no two Inits at once")
	assert.Equal(t, int32(2), r.inits.Load(), "the failed Init, and one retry for all the callers")
}

// parkedOnRetryLock counts the goroutines that wait for the lock of the retries of the failed Inits of mgr (the stack
// shows the receiver, so the other managers of the parallel tests are not counted).
func parkedOnRetryLock(mgr *retrievermanager.Manager) int {
	marker := fmt.Sprintf("(*Manager).retryFailedInit(%p", mgr)

	buf := make([]byte, 1<<20)
	buf = buf[:runtime.Stack(buf, true)]

	parked := 0

	for stack := range strings.SplitSeq(string(buf), "\n\n") {
		header, _, _ := strings.Cut(stack, "\n")
		if strings.Contains(header, "sync.Mutex.Lock") && strings.Contains(stack, marker) {
			parked++
		}
	}

	return parked
}

func timeZero() time.Time { return time.Time{} }
